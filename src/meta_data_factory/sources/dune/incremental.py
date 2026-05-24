from __future__ import annotations

import json
import os
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from meta_data_factory.sources.dune.config import load_dune_config, select_metrics
from meta_data_factory.sources.dune.fetch import fetch_many_dune_metrics
from meta_data_factory.sources.dune.bronze import write_many_dune_bronze
from meta_data_factory.sources.dune.manifest import utc_now_iso, write_json


DUNE_INCREMENTAL_ORCHESTRATOR_VERSION = "sprint84G_true_window_incremental_append_only_v1"


@dataclass(frozen=True)
class DuneIncrementalWindow:
    metric: str
    start: str
    end: str
    date_token: str
    granularity: str
    raw_manifest_path: str
    bronze_manifest_path: str
    bronze_path: str
    action: str
    reasons: list[str]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class DuneIncrementalResult:
    status: str
    run_id: str
    metrics: list[str]
    start: str
    end: str
    granularity: str
    planned_windows: list[DuneIncrementalWindow]
    fetch_results: list[dict[str, Any]]
    bronze_results: list[dict[str, Any]]
    silver_results: list[dict[str, Any]]
    journal_path: str
    watermark_path: str
    lock_path: str | None
    dry_run: bool = False

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["planned_windows"] = [w.to_dict() for w in self.planned_windows]
        payload["summary"] = {
            "window_count": len(self.planned_windows),
            "fetch_count": len(self.fetch_results),
            "bronze_count": len(self.bronze_results),
            "silver_count": len(self.silver_results),
            "skipped_windows": sum(1 for w in self.planned_windows if w.action == "skip"),
            "work_windows": sum(1 for w in self.planned_windows if w.action != "skip"),
        }
        return payload


def _date_token(ts: pd.Timestamp | str) -> str:
    return pd.Timestamp(ts).strftime("%Y-%m")


def _month_windows(start: str, end: str) -> list[tuple[str, str, str]]:
    s = pd.Timestamp(start, tz="UTC").normalize()
    e = pd.Timestamp(end, tz="UTC").normalize()
    if e <= s:
        raise ValueError(f"Fenêtre Dune incrémentale invalide: start={start}, end={end}")
    out: list[tuple[str, str, str]] = []
    cur = s
    while cur < e:
        nxt = min(cur + pd.offsets.MonthBegin(1), e)
        out.append((cur.strftime("%Y-%m-%d"), nxt.strftime("%Y-%m-%d"), _date_token(cur)))
        cur = nxt
    return out


def _raw_manifest_path(raw_root: str | Path, metric: str, granularity: str, token: str) -> Path:
    year, month = token.split("-")
    return Path(raw_root) / "dune" / metric / granularity / year / month / f"dune_{metric}_{granularity}_{token}.manifest.json"


def _bronze_paths(bronze_root: str | Path, metric: str, granularity: str, token: str) -> tuple[Path, Path]:
    year, month = token.split("-")
    base = Path(bronze_root) / "dune" / metric / granularity / year / month
    stem = f"dune_{metric}_{granularity}_{token}"
    return base / f"{stem}.parquet", base / f"{stem}.manifest.json"


def _silver_output_path(output_root: str | Path, symbol: str, interval: str, token: str) -> Path:
    year, month = token.split("-")
    return Path(output_root) / symbol.upper() / interval / year / month / f"silver_dune_merged_{symbol.upper()}_{interval}_{token}.parquet"


def _read_json(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def _strict_bronze_valid(bronze_manifest_path: Path) -> bool:
    manifest = _read_json(bronze_manifest_path)
    fp = manifest.get("bronze_fingerprint")
    return bool(manifest and fp and fp.get("hash") and manifest.get("bronze_cache_policy_version"))


def _is_done(raw_manifest: Path, bronze_manifest: Path, silver_path: Path | None, *, require_silver: bool) -> bool:
    raw_ok = raw_manifest.exists()
    bronze_ok = _strict_bronze_valid(bronze_manifest)
    silver_ok = True if not require_silver else bool(silver_path and silver_path.exists())
    return raw_ok and bronze_ok and silver_ok


def plan_dune_incremental_windows(
    *,
    metrics: list[str] | None,
    start: str,
    end: str,
    granularity: str,
    config_path: str | Path = "config/dune/dune_metrics.yml",
    raw_root: str | Path = "data_raw",
    bronze_root: str | Path = "data_bronze",
    silver_output_root: str | Path | None = None,
    symbol: str | None = None,
    interval: str | None = None,
    require_silver: bool = False,
) -> list[DuneIncrementalWindow]:
    cfg = load_dune_config(config_path)
    selected = select_metrics(cfg, metrics)
    windows = _month_windows(start, end)
    planned: list[DuneIncrementalWindow] = []
    for m in selected:
        for w_start, w_end, token in windows:
            raw_manifest = _raw_manifest_path(raw_root, m.metric, granularity, token)
            bronze_path, bronze_manifest = _bronze_paths(bronze_root, m.metric, granularity, token)
            silver_path = _silver_output_path(silver_output_root, symbol or "BTCUSDT", interval or "1h", token) if silver_output_root and require_silver else None
            reasons: list[str] = []
            if not raw_manifest.exists():
                reasons.append("missing_raw_manifest")
            if not bronze_manifest.exists():
                reasons.append("missing_bronze_manifest")
            elif not _strict_bronze_valid(bronze_manifest):
                reasons.append("invalid_or_non_strict_bronze_manifest")
            if require_silver and silver_path is not None and not silver_path.exists():
                reasons.append("missing_silver_output")
            action = "skip" if _is_done(raw_manifest, bronze_manifest, silver_path, require_silver=require_silver) else "fetch_bronze_merge"
            planned.append(DuneIncrementalWindow(
                metric=m.metric,
                start=w_start,
                end=w_end,
                date_token=token,
                granularity=granularity,
                raw_manifest_path=str(raw_manifest),
                bronze_manifest_path=str(bronze_manifest),
                bronze_path=str(bronze_path),
                action=action,
                reasons=reasons,
            ))
    return planned


class _PartitionLock:
    def __init__(self, lock_root: str | Path, run_id: str) -> None:
        self.path = Path(lock_root) / "dune" / f"incremental_{run_id}.lock"
        self.acquired = False

    def __enter__(self) -> Path:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(self.path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(json.dumps({"created_at": utc_now_iso()}, ensure_ascii=False))
        self.acquired = True
        return self.path

    def __exit__(self, exc_type, exc, tb) -> None:
        if self.acquired:
            try:
                self.path.unlink(missing_ok=True)
            except Exception:
                pass


def _append_journal(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str) + "\n")


def _write_watermark(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True, default=str), encoding="utf-8")
    os.replace(tmp, path)


def run_dune_incremental_orchestrator(
    *,
    metrics: list[str] | None,
    start: str,
    end: str,
    granularity: str = "1d",
    config_path: str | Path = "config/dune/dune_metrics.yml",
    raw_root: str | Path = "data_raw",
    bronze_root: str | Path = "data_bronze",
    binance_silver_root: str | Path = "data_silver",
    output_root: str | Path = "data_silver_dune",
    symbol: str = "BTCUSDT",
    interval: str = "1h",
    api_key: str | None = None,
    mode: str = "sql-direct",
    timeout: float = 60.0,
    poll_interval: float = 5.0,
    max_wait_sec: float = 1800.0,
    result_limit: int = 10000,
    max_rows: int | None = None,
    force_dune_execute: bool = False,
    max_dune_queries_per_run: int | None = 1,
    max_dune_days_per_run: int | None = 31,
    tolerance: str = "7D",
    dune_publication_lag: str | None = None,
    availability_mode: str = "reconstructed_hourly",
    pit_as_of_time: str | None = None,
    reuse_raw: bool = True,
    reuse_bronze: bool = True,
    reuse_silver: bool = True,
    overwrite: bool = False,
    dry_run: bool = False,
    skip_silver: bool = False,
    journal_root: str | Path = "manifests/dune_incremental",
    lock_root: str | Path = "manifests/locks",
) -> DuneIncrementalResult:
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:8]
    selected = [m.metric for m in select_metrics(load_dune_config(config_path), metrics)]
    planned = plan_dune_incremental_windows(
        metrics=selected,
        start=start,
        end=end,
        granularity=granularity,
        config_path=config_path,
        raw_root=raw_root,
        bronze_root=bronze_root,
        silver_output_root=output_root,
        symbol=symbol,
        interval=interval,
        require_silver=not skip_silver,
    )
    journal_path = Path(journal_root) / "journal.jsonl"
    watermark_path = Path(journal_root) / "watermarks.json"

    if dry_run:
        return DuneIncrementalResult(
            status="planned",
            run_id=run_id,
            metrics=selected,
            start=start,
            end=end,
            granularity=granularity,
            planned_windows=planned,
            fetch_results=[],
            bronze_results=[],
            silver_results=[],
            journal_path=str(journal_path),
            watermark_path=str(watermark_path),
            lock_path=None,
            dry_run=True,
        )

    fetch_results: list[dict[str, Any]] = []
    bronze_results: list[dict[str, Any]] = []
    silver_results: list[dict[str, Any]] = []
    status = "ok"
    completed_tokens: set[str] = set()

    with _PartitionLock(lock_root, run_id) as lock_path:
        _append_journal(journal_path, {"event": "start", "run_id": run_id, "created_at": utc_now_iso(), "version": DUNE_INCREMENTAL_ORCHESTRATOR_VERSION, "metrics": selected, "start": start, "end": end, "granularity": granularity})
        for w_start, w_end, token in _month_windows(start, end):
            token_metrics = [w.metric for w in planned if w.date_token == token and w.action != "skip"]
            if token_metrics:
                _append_journal(journal_path, {"event": "window_start", "run_id": run_id, "date_token": token, "metrics": token_metrics, "start": w_start, "end": w_end, "created_at": utc_now_iso()})
                fetched = fetch_many_dune_metrics(
                    metrics=token_metrics,
                    start=w_start,
                    end=w_end,
                    config_path=config_path,
                    raw_root=raw_root,
                    granularity=granularity,
                    api_key=api_key,
                    overwrite=overwrite,
                    reuse_raw=reuse_raw,
                    mode=mode,
                    timeout=timeout,
                    poll_interval=poll_interval,
                    max_wait_sec=max_wait_sec,
                    result_limit=result_limit,
                    max_rows=max_rows,
                    dry_run_cost_plan=False,
                    force_dune_execute=force_dune_execute,
                    max_dune_queries_per_run=max_dune_queries_per_run,
                    max_dune_days_per_run=max_dune_days_per_run,
                    append_only=True,
                )
                fetch_results.extend([r.to_dict() for r in fetched])
                bronzed = write_many_dune_bronze(
                    metrics=token_metrics,
                    start=w_start,
                    end=w_end,
                    config_path=config_path,
                    raw_root=raw_root,
                    bronze_root=bronze_root,
                    granularity=granularity,
                    overwrite=overwrite,
                    reuse_bronze=reuse_bronze,
                    append_only=True,
                )
                bronze_results.extend([r.to_dict() for r in bronzed])
                _append_journal(journal_path, {"event": "window_bronze_done", "run_id": run_id, "date_token": token, "fetch": [r.to_dict() for r in fetched], "bronze": [r.to_dict() for r in bronzed], "created_at": utc_now_iso()})
            else:
                _append_journal(journal_path, {"event": "window_skip", "run_id": run_id, "date_token": token, "reason": "raw_bronze_silver_up_to_date", "created_at": utc_now_iso()})

            if not skip_silver:
                try:
                    from meta_data_factory.normalization.dune_silver import DuneSilverIntegrator, DuneSilverError
                    engine = DuneSilverIntegrator(binance_silver_root=binance_silver_root, dune_bronze_root=bronze_root, output_root=output_root)
                    res = engine.merge_symbol_period(
                        symbol=symbol,
                        interval=interval,
                        date_token=token,
                        metrics=selected,
                        config_path=config_path,
                        granularity=granularity,
                        overwrite=(overwrite and not reuse_silver),
                        reuse_silver=reuse_silver,
                        tolerance=tolerance,
                        publication_lag=dune_publication_lag,
                        availability_mode=availability_mode,
                        pit_as_of_time=pit_as_of_time,
                    )
                    silver_results.append(res.to_dict())
                    _append_journal(journal_path, {"event": "window_silver_done", "run_id": run_id, "date_token": token, "silver": res.to_dict(), "created_at": utc_now_iso()})
                except DuneSilverError as exc:
                    status = "partial"
                    silver_results.append({"date_token": token, "status": "skipped_or_error", "error_type": "DuneSilverError", "message": str(exc)})
                    _append_journal(journal_path, {"event": "window_silver_error", "run_id": run_id, "date_token": token, "message": str(exc), "created_at": utc_now_iso()})
            completed_tokens.add(token)

        watermark = {
            "version": DUNE_INCREMENTAL_ORCHESTRATOR_VERSION,
            "updated_at": utc_now_iso(),
            "last_run_id": run_id,
            "metrics": selected,
            "granularity": granularity,
            "requested_start": start,
            "requested_end": end,
            "completed_date_tokens": sorted(completed_tokens),
            "status": status,
            "journal_path": str(journal_path),
        }
        _write_watermark(watermark_path, watermark)
        _append_journal(journal_path, {"event": "end", "run_id": run_id, "status": status, "watermark_path": str(watermark_path), "created_at": utc_now_iso()})

    return DuneIncrementalResult(
        status=status,
        run_id=run_id,
        metrics=selected,
        start=start,
        end=end,
        granularity=granularity,
        planned_windows=planned,
        fetch_results=fetch_results,
        bronze_results=bronze_results,
        silver_results=silver_results,
        journal_path=str(journal_path),
        watermark_path=str(watermark_path),
        lock_path=None,
        dry_run=False,
    )
