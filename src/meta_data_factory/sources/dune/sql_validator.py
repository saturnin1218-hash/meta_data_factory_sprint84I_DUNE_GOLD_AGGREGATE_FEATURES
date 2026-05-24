from __future__ import annotations

import json
import re
from dataclasses import dataclass, asdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from .config import load_dune_config, select_metrics
from .sql_manager import load_sql, render_sql
from .schemas import RAW_REQUIRED_COLUMNS, SUPPORTED_GRANULARITIES


class DuneSqlValidationError(RuntimeError):
    pass


@dataclass
class DuneSqlValidationResult:
    metric: str
    status: str
    sql_path: str | None
    query_hash: str | None
    rendered_sql_path: str | None = None
    expected_columns: list[str] | None = None
    local_issues: list[dict[str, Any]] | None = None
    execution_id: str | None = None
    row_count: int | None = None
    returned_columns: list[str] | None = None
    missing_columns: list[str] | None = None
    error_type: str | None = None
    message: str | None = None
    recommendation: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


_FORBIDDEN_PATTERNS = [
    (r"cal\.timestamp", "avoid_alias_timestamp", "Utilise un alias interne non ambigu, par ex. bucket_ts, puis alias AS timestamp au SELECT final."),
    (r"WHERE\s+false", "placeholder_where_false", "Requête placeholder: elle ne peut jamais retourner de lignes."),
]


def _local_lint_sql(sql: str, *, metric: str) -> list[dict[str, Any]]:
    issues: list[dict[str, Any]] = []
    for pattern, code, recommendation in _FORBIDDEN_PATTERNS:
        if re.search(pattern, sql, flags=re.IGNORECASE):
            issues.append({"severity": "error", "code": code, "pattern": pattern, "recommendation": recommendation})
    for token in ("{{start_date}}", "{{end_date}}", "{{granularity}}", "{{output_granularity}}"):
        if token not in sql:
            # output_granularity is useful but not mandatory for legacy query-id style SQL.
            sev = "warning" if token == "{{output_granularity}}" else "error"
            issues.append({"severity": sev, "code": "missing_template_token", "token": token})
    if "metric_name" not in sql.lower():
        issues.append({"severity": "error", "code": "missing_metric_name_output"})
    # The canonical Dune Bronze schema expects these names after raw normalization.
    for col in sorted(RAW_REQUIRED_COLUMNS):
        if col.lower() not in sql.lower():
            issues.append({"severity": "warning", "code": "canonical_column_not_obvious", "column": col})
    return issues


def _default_probe_window(start: str, end: str, days: int = 7) -> tuple[str, str]:
    s = datetime.fromisoformat(start[:10])
    e = min(datetime.fromisoformat(end[:10]), s + timedelta(days=days))
    if e <= s:
        e = s + timedelta(days=1)
    return s.date().isoformat(), e.date().isoformat()


def render_metric_sql(
    metric: str,
    *,
    start: str,
    end: str,
    granularity: str = "1d",
    config_path: str | Path = "config/dune/dune_metrics.yml",
    output_dir: str | Path = "manifests/dune_sql_debug/rendered_sql",
) -> DuneSqlValidationResult:
    cfg = select_metrics(load_dune_config(config_path), [metric])[0]
    local = load_sql(metric, cfg.sql_path)
    gran = granularity
    rendered = render_sql(local.sql, start=start, end=end, granularity=gran)
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{metric}_{start}_{end}_{granularity}.sql".replace(":", "-")
    out_path.write_text(rendered, encoding="utf-8")
    issues = _local_lint_sql(local.sql, metric=metric)
    status = "ok" if not any(i.get("severity") == "error" for i in issues) else "error"
    return DuneSqlValidationResult(
        metric=metric,
        status=status,
        sql_path=str(local.path),
        query_hash=local.query_hash,
        rendered_sql_path=str(out_path),
        expected_columns=sorted(RAW_REQUIRED_COLUMNS),
        local_issues=issues,
        recommendation="fix_sql_before_live_execution" if status == "error" else "safe_for_live_probe",
    )


def validate_metric_sql_live(
    metric: str,
    *,
    start: str,
    end: str,
    granularity: str = "1d",
    config_path: str | Path = "config/dune/dune_metrics.yml",
    api_key: str | None = None,
    output_dir: str | Path = "manifests/dune_sql_debug",
    timeout: float = 60.0,
    poll_interval: float = 5.0,
    max_wait_sec: float = 900.0,
    result_limit: int = 100,
) -> DuneSqlValidationResult:
    # Import locally so local lint/rendering remains usable without requests/API key.
    from meta_data_factory.secrets import get_secret
    from .client import DuneClient

    rendered_result = render_metric_sql(metric, start=start, end=end, granularity=granularity, config_path=config_path, output_dir=Path(output_dir) / "rendered_sql")
    if rendered_result.status == "error":
        return rendered_result

    sql = Path(rendered_result.rendered_sql_path or "").read_text(encoding="utf-8")
    resolved_key = get_secret("DUNE_API_KEY", explicit_value=api_key, required=True, min_length=8)
    client = DuneClient(resolved_key, timeout=timeout)
    try:
        exec_payload = client.execute_sql(sql)
        execution_id = str(exec_payload.get("execution_id") or exec_payload.get("executionId"))
        status_payload = client.wait_for_completion(execution_id, poll_interval=poll_interval, max_wait_sec=max_wait_sec)
        rows, result_payload = client.fetch_all_results(execution_id, limit=result_limit, max_rows=result_limit)
        returned_cols = sorted(rows[0].keys()) if rows else []
        expected = set(RAW_REQUIRED_COLUMNS)
        missing = sorted(expected.difference(returned_cols)) if returned_cols else []
        status = "ok" if rows and not missing else "empty_suspect" if not rows else "schema_mismatch"
        recommendation = "usable_for_fetch" if status == "ok" else "inspect_rendered_sql_and_dune_schema"
        out = DuneSqlValidationResult(
            metric=metric,
            status=status,
            sql_path=rendered_result.sql_path,
            query_hash=rendered_result.query_hash,
            rendered_sql_path=rendered_result.rendered_sql_path,
            expected_columns=sorted(RAW_REQUIRED_COLUMNS),
            local_issues=rendered_result.local_issues,
            execution_id=execution_id,
            row_count=len(rows),
            returned_columns=returned_cols,
            missing_columns=missing,
            recommendation=recommendation,
        )
    except Exception as exc:
        out = DuneSqlValidationResult(
            metric=metric,
            status="failed",
            sql_path=rendered_result.sql_path,
            query_hash=rendered_result.query_hash,
            rendered_sql_path=rendered_result.rendered_sql_path,
            expected_columns=sorted(RAW_REQUIRED_COLUMNS),
            local_issues=rendered_result.local_issues,
            error_type=type(exc).__name__,
            message=str(exc),
            recommendation="fix_sql_or_schema_drift_before_global_run",
        )

    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    report_path = out_dir / f"dune_sql_validation_{metric}_{start}_{end}.json"
    report_path.write_text(json.dumps(out.to_dict(), ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    return out


def validate_many_metric_sql(
    metrics: list[str],
    *,
    start: str,
    end: str,
    granularity: str = "1d",
    config_path: str | Path = "config/dune/dune_metrics.yml",
    api_key: str | None = None,
    live: bool = False,
    output_dir: str | Path = "manifests/dune_sql_debug",
) -> dict[str, Any]:
    probe_start, probe_end = _default_probe_window(start, end)
    results = []
    for metric in metrics:
        if live:
            res = validate_metric_sql_live(metric, start=probe_start, end=probe_end, granularity=granularity, config_path=config_path, api_key=api_key, output_dir=output_dir)
        else:
            res = render_metric_sql(metric, start=probe_start, end=probe_end, granularity=granularity, config_path=config_path, output_dir=Path(output_dir) / "rendered_sql")
        results.append(res.to_dict())
    status = "ok" if all(r.get("status") == "ok" for r in results) else "needs_attention"
    report = {"status": status, "live": live, "probe_start": probe_start, "probe_end": probe_end, "results": results}
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "dune_sql_validation_summary.json").write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    return report
