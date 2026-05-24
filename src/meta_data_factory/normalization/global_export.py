
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Iterable

import pandas as pd

from meta_data_factory.governance.feature_registry import audit_feature_registry
from meta_data_factory.governance.metadata_rules import load_metadata_rules, validate_metadata_rules, MetadataRulePolicyError
from meta_data_factory.governance.metadata_engine import build_execution_plan


class GlobalExportError(RuntimeError):
    pass


@dataclass(frozen=True)
class GlobalExportResult:
    symbol: str
    interval: str
    start: str
    end: str
    output_path: str
    manifest_path: str
    row_count: int
    column_count: int
    source_file_count: int
    duplicate_timestamp_count: int
    duration_sec: float
    reused: bool = False
    write_mode: str = "single-file"
    cache_hit: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)



def _read_json_if_exists(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    try:
        with path.open('r', encoding='utf-8') as f:
            return json.load(f)
    except Exception:
        return None


def _file_fingerprint(path: Path) -> dict[str, Any]:
    stat = path.stat()
    manifest_path = path.with_suffix('.manifest.json')
    manifest = _read_json_if_exists(manifest_path)
    manifest_digest = None
    if manifest is not None:
        payload = json.dumps(manifest, sort_keys=True, default=str).encode('utf-8')
        manifest_digest = hashlib.sha256(payload).hexdigest()
    return {
        'path': str(path),
        'size_bytes': int(stat.st_size),
        'mtime_ns': int(stat.st_mtime_ns),
        'manifest_path': str(manifest_path) if manifest_path.exists() else None,
        'manifest_sha256': manifest_digest,
    }


def _dependency_graph(files: list[Path], *, symbol: str, interval: str, start: str, end: str, write_mode: str) -> dict[str, Any]:
    deps = [_file_fingerprint(p) for p in files]
    payload = {
        'dependency_graph_version': 'sprint68_71_v1',
        'symbol': symbol,
        'interval': interval,
        'start': start,
        'end': end,
        'write_mode': write_mode,
        'source_files': deps,
    }
    payload['dependency_signature'] = hashlib.sha256(
        json.dumps(payload, sort_keys=True, default=str).encode('utf-8')
    ).hexdigest()
    return payload


def _cache_is_valid(manifest: dict[str, Any] | None, deps: dict[str, Any], out_path: Path, write_mode: str) -> bool:
    if manifest is None:
        return False
    if manifest.get('dependency_signature') != deps.get('dependency_signature'):
        return False
    if manifest.get('write_mode', 'single-file') != write_mode:
        return False
    if write_mode == 'dataset':
        return out_path.exists() and any(out_path.rglob('*.parquet'))
    return out_path.exists()


def _filter_prepare_part(path: Path, s: pd.Timestamp, e: pd.Timestamp) -> pd.DataFrame:
    part = pd.read_parquet(path)
    if 'timestamp' not in part.columns:
        raise GlobalExportError(f'Fichier Silver sans timestamp: {path}')
    part = part.copy()
    part['timestamp'] = pd.to_datetime(part['timestamp'], utc=True, errors='coerce')
    part = part.loc[part['timestamp'].notna()].copy()
    part = part.loc[(part['timestamp'] >= s) & (part['timestamp'] < e)].copy()
    part['_gold_source_file'] = str(path)
    return part


def _combine_feature_registry_audits(audits: list[dict[str, Any]]) -> dict[str, Any]:
    if not audits:
        return {'strict_pass': True, 'audited_part_count': 0}
    unregistered = []
    summaries: dict[str, Any] = {}
    strict_pass = True
    for audit in audits:
        strict_pass = bool(strict_pass and audit.get('strict_pass', False))
        unregistered.extend(audit.get('unregistered_columns', []) or [])
        for group, payload in (audit.get('source_group_summary', {}) or {}).items():
            item = summaries.setdefault(group, {'column_count': 0, 'columns': set(), 'pit_safe': payload.get('pit_safe')})
            cols = payload.get('columns', []) or []
            item['columns'].update(cols)
            item['column_count'] = len(item['columns'])
    for payload in summaries.values():
        payload['columns'] = sorted(payload['columns'])
    return {
        'strict_pass': strict_pass,
        'audited_part_count': len(audits),
        'unregistered_columns_count': len(set(unregistered)),
        'unregistered_columns': sorted(set(unregistered)),
        'source_group_summary': summaries,
    }


_GOLD_TECHNICAL_SUFFIX_RE = re.compile(r".*_[xy]$")


def _gold_forbidden_suffix_columns(columns: Iterable[str]) -> list[str]:
    """Return ambiguous pandas merge suffix columns forbidden in clean Gold.

    Columns ending in `_x` / `_y` are almost always accidental merge leftovers.
    They are forbidden in Gold because their source semantics are ambiguous and
    can silently introduce leakage if a future/right-side timestamp is consumed.
    """
    return sorted({str(c) for c in columns if _GOLD_TECHNICAL_SUFFIX_RE.match(str(c))})


def _rename_or_drop_duplicate_column(df: pd.DataFrame, *, source: str, target: str) -> tuple[pd.DataFrame, dict[str, Any] | None]:
    if source not in df.columns:
        return df, None
    report: dict[str, Any] = {"source": source, "target": target}
    if target in df.columns:
        left = df[target]
        right = df[source]
        equal = bool(left.fillna(pd.NaT).equals(right.fillna(pd.NaT)))
        if not equal:
            raise GlobalExportError(f"Gold schema clean: impossible de fusionner {source} vers {target}: valeurs différentes")
        df = df.drop(columns=[source])
        report["action"] = "dropped_duplicate_equal_to_existing_target"
    else:
        df = df.rename(columns={source: target})
        report["action"] = "renamed"
    return df, report


def _clean_gold_schema(df: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Normalize final Gold schema and block ambiguous merge suffixes.

    Sprint 70M3 policy:
    - `bar_open_time_x` becomes `binance_bar_open_time`;
    - `bar_open_time_y` becomes `deribit_opt_hist_bar_open_time`;
    - no remaining column may end with `_x` or `_y`.
    """
    out = df.copy()
    renames: list[dict[str, Any]] = []
    for source, target in (
        ("bar_open_time_x", "binance_bar_open_time"),
        ("bar_open_time_y", "deribit_opt_hist_bar_open_time"),
    ):
        out, report = _rename_or_drop_duplicate_column(out, source=source, target=target)
        if report is not None:
            renames.append(report)

    forbidden = _gold_forbidden_suffix_columns(out.columns)
    if forbidden:
        raise GlobalExportError(
            "Gold schema clean: colonnes ambiguës suffixées _x/_y interdites: "
            + ", ".join(forbidden[:50])
        )
    return out, {
        "policy_version": "gold_schema_clean_v70m3",
        "renamed_columns": renames,
        "forbidden_suffix_column_count": 0,
        "forbidden_suffix_columns": [],
    }



_GOLD_TIME_COLUMN_HINTS = (
    "timestamp",
    "time",
    "date",
    "available_at",
    "published_at",
    "vintage",
)

_GOLD_AVAILABILITY_EXEMPT_COLUMNS = {
    # Raw/top-of-next-bar Deribit aggregate timestamp. The causal key consumed by
    # Gold is deribit_opt_hist_merge_available_at, which is validated below.
    "deribit_opt_hist_available_at",
}


def _is_datetime_dtype(dtype: Any) -> bool:
    return bool(pd.api.types.is_datetime64_any_dtype(dtype))


def _datetime_tz_name(dtype: Any) -> str | None:
    tz = getattr(dtype, "tz", None)
    return str(tz) if tz is not None else None


def _looks_temporal_column(name: str) -> bool:
    n = str(name).lower()
    return any(hint in n for hint in _GOLD_TIME_COLUMN_HINTS)


def _gold_temporal_contract_qa(df: pd.DataFrame) -> dict[str, Any]:
    """Validate the final Gold time contract.

    Sprint 70M4 policy:
    - every datetime-typed column must be timezone-aware UTC;
    - no column that looks temporal may be a naive datetime;
    - timestamp and decision_timestamp must be identical when both exist;
    - model-facing availability timestamps must be <= decision_timestamp.

    This prevents silent UTC/local-time regressions and classic off-by-one-bar
    lookahead bugs when new source families are added.
    """
    datetime_columns: list[str] = []
    non_utc_datetime_columns: list[dict[str, Any]] = []
    naive_datetime_columns: list[str] = []
    object_temporal_columns: list[str] = []

    for col in df.columns:
        dtype = df[col].dtype
        if _is_datetime_dtype(dtype):
            datetime_columns.append(str(col))
            tz_name = _datetime_tz_name(dtype)
            if tz_name is None:
                naive_datetime_columns.append(str(col))
            elif tz_name not in {"UTC", "datetime.timezone.utc"}:
                non_utc_datetime_columns.append({"column": str(col), "timezone": tz_name})
        elif _looks_temporal_column(str(col)) and pd.api.types.is_object_dtype(dtype):
            # Do not fail on object columns automatically, but surface them: they
            # should normally be categorical policies, not timestamp payloads.
            object_temporal_columns.append(str(col))

    if naive_datetime_columns or non_utc_datetime_columns:
        raise GlobalExportError(
            "Gold temporal contract: toutes les colonnes datetime doivent être timezone-aware UTC. "
            f"naive={naive_datetime_columns[:50]} non_utc={non_utc_datetime_columns[:50]}"
        )

    timestamp_decision_mismatch_count = None
    if "timestamp" in df.columns and "decision_timestamp" in df.columns:
        ts = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
        dec = pd.to_datetime(df["decision_timestamp"], utc=True, errors="coerce")
        mismatch = ts.notna() & dec.notna() & (ts != dec)
        timestamp_decision_mismatch_count = int(mismatch.sum())
        if timestamp_decision_mismatch_count:
            raise GlobalExportError(
                "Gold temporal contract: timestamp doit être égal à decision_timestamp. "
                f"mismatch_count={timestamp_decision_mismatch_count}"
            )

    availability_columns = []
    availability_leakage_counts: dict[str, int] = {}
    if "decision_timestamp" in df.columns:
        decision = pd.to_datetime(df["decision_timestamp"], utc=True, errors="coerce")
    else:
        decision = pd.to_datetime(df["timestamp"], utc=True, errors="coerce") if "timestamp" in df.columns else None

    if decision is not None:
        for col in df.columns:
            name = str(col)
            lower = name.lower()
            if name in _GOLD_AVAILABILITY_EXEMPT_COLUMNS:
                continue
            if (
                lower.endswith("available_at")
                or lower.endswith("feature_available_at")
                or lower.endswith("merge_available_at")
                or lower.endswith("published_at")
            ) and _is_datetime_dtype(df[col].dtype):
                availability_columns.append(name)
                values = pd.to_datetime(df[col], utc=True, errors="coerce")
                leak = values.notna() & decision.notna() & (values > decision)
                count = int(leak.sum())
                if count:
                    availability_leakage_counts[name] = count

    if availability_leakage_counts:
        raise GlobalExportError(
            "Gold temporal contract: certaines colonnes available_at/published_at dépassent decision_timestamp: "
            + json.dumps(availability_leakage_counts, sort_keys=True)
        )

    return {
        "policy_version": "gold_temporal_contract_v70m4",
        "datetime_column_count": len(datetime_columns),
        "datetime_columns": datetime_columns,
        "timezone_required": "UTC",
        "naive_datetime_columns": naive_datetime_columns,
        "non_utc_datetime_columns": non_utc_datetime_columns,
        "object_temporal_columns_review": object_temporal_columns,
        "timestamp_decision_mismatch_count": timestamp_decision_mismatch_count,
        "availability_columns_checked": sorted(availability_columns),
        "availability_leakage_counts": availability_leakage_counts,
        "availability_exempt_columns": sorted(_GOLD_AVAILABILITY_EXEMPT_COLUMNS),
        "status": "passed",
    }


def _gold_governance_contract_qa(feature_registry_audit: dict[str, Any]) -> dict[str, Any]:
    """Lock the final Gold governance contract.

    Sprint 70M5 policy:
    - the registry audit must be strict-pass;
    - every Gold column must be registered;
    - all present source groups must be declared PIT-safe.

    This turns the registry from a descriptive report into a release gate for
    clean Gold exports. New features must be documented before they can enter
    the governed Gold layer.
    """
    errors: list[str] = []
    unregistered_count = int(feature_registry_audit.get("unregistered_columns_count", 0) or 0)
    if not bool(feature_registry_audit.get("strict_pass", False)):
        errors.append("feature_registry_strict_pass_false")
    if unregistered_count:
        errors.append(f"unregistered_columns_count={unregistered_count}")

    non_pit_groups: list[str] = []
    for group_name, payload in (feature_registry_audit.get("source_group_summary", {}) or {}).items():
        try:
            count = int(payload.get("column_count", 0) or 0)
        except Exception:
            count = 0
        if count > 0 and payload.get("pit_expected") is not True:
            non_pit_groups.append(str(group_name))
    if non_pit_groups:
        errors.append("non_pit_source_groups=" + ",".join(sorted(non_pit_groups)))

    if errors:
        raise GlobalExportError("Gold governance contract failed: " + "; ".join(errors[:20]))

    return {
        "policy_version": "gold_governance_contract_v70m5",
        "registry_version": feature_registry_audit.get("registry_version"),
        "strict_pass": True,
        "unregistered_columns_count": 0,
        "non_pit_source_groups": [],
        "status": "passed",
    }

def _atomic_write_parquet(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + '.tmp.parquet')
    df.to_parquet(tmp, index=False)
    os.replace(tmp, path)


def _atomic_write_json(payload: dict[str, Any], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + '.tmp')
    with tmp.open('w', encoding='utf-8') as f:
        json.dump(payload, f, ensure_ascii=False, indent=2, sort_keys=True, default=str)
    os.replace(tmp, path)


def _date_tokens_between(start: str, end: str) -> list[str]:
    s = pd.Timestamp(start, tz='UTC')
    e = pd.Timestamp(end, tz='UTC')
    if e <= s:
        raise GlobalExportError(f'Période invalide: start={start} end={end}')
    months: list[str] = []
    cur = pd.Timestamp(year=s.year, month=s.month, day=1, tz='UTC')
    while cur < e:
        months.append(f'{cur.year:04d}-{cur.month:02d}')
        cur = cur + pd.offsets.MonthBegin(1)
    return months


def _safe_date(value: str) -> str:
    return re.sub(r'[^0-9A-Za-z_-]+', '-', str(value)).strip('-')


def _candidate_monthly_files(root: Path, symbol: str, interval: str, date_token: str) -> list[Path]:
    year, month = date_token.split('-')
    base = root / symbol.upper() / interval / year / month
    return [
        # Sprint 70L: final Gold must prefer the clean all-source Silver that already
        # contains the simple Deribit historical options merge (70K/70K2).
        # Order matters: prefer most enriched, PIT-safe, non-alpha files first.
        base / f'silver_deribit_options_history_merged_{symbol.upper()}_{interval}_{date_token}.parquet',
        base / f'silver_deribit_merged_{symbol.upper()}_{interval}_{date_token}.parquet',
        base / f'silver_dune_merged_{symbol.upper()}_{interval}_{date_token}.parquet',
        base / f'silver_yfinance_merged_{symbol.upper()}_{interval}_{date_token}.parquet',
        base / f'silver_defillama_merged_{symbol.upper()}_{interval}_{date_token}.parquet',
        base / f'silver_merged_{symbol.upper()}_{interval}_{date_token}.parquet',
    ]


def _resolve_monthly_files(root: Path, symbol: str, interval: str, date_tokens: Iterable[str]) -> tuple[list[Path], list[str]]:
    files: list[Path] = []
    missing: list[str] = []
    for dt in date_tokens:
        found = None
        for candidate in _candidate_monthly_files(root, symbol, interval, dt):
            if candidate.exists():
                found = candidate
                break
        if found is None:
            missing.append(dt)
        else:
            files.append(found)
    return files, missing


def default_warmup_policy() -> dict[str, Any]:
    return {
        'policy_version': 'warmup_v1',
        'description': 'Rolling/momentum features are allowed to be null until their lookback window is available.',
        'rules': {
            'feature_dl_stablecoin_liquidity_7d': {'warmup_required_days': 7, 'nan_allowed_reason': 'rolling_7d_warmup'},
            'feature_dl_stablecoin_liquidity_30d': {'warmup_required_days': 30, 'nan_allowed_reason': 'rolling_30d_warmup'},
            'dl_chain_tvl_primary_momentum_7d': {'warmup_required_days': 7, 'nan_allowed_reason': 'rolling_7d_warmup'},
            'dl_chain_tvl_primary_momentum_30d': {'warmup_required_days': 30, 'nan_allowed_reason': 'rolling_30d_warmup'},
            'dl_stablecoins_primary_momentum_7d': {'warmup_required_days': 7, 'nan_allowed_reason': 'rolling_7d_warmup'},
            'dl_stablecoins_primary_momentum_30d': {'warmup_required_days': 30, 'nan_allowed_reason': 'rolling_30d_warmup'},
        },
    }


def default_nan_policy() -> dict[str, Any]:
    return {
        'policy_version': 'nan_policy_v1',
        'allowed_nan_reasons': [
            'market_closed',
            'source_publication_lag',
            'rolling_feature_warmup',
            'ticker_history_starts_after_period_start',
            'paid_or_unavailable_dataset_skipped',
        ],
        'critical_non_null_patterns': [
            '^timestamp$', '^open$', '^high$', '^low$', '^close$', '^volume$', '^symbol$'
        ],
        'source_prefixes': {
            'macro': '^macro_',
            'defillama': '^(dl_|feature_dl_)',
            'yfinance': '^yf_',
            'deribit': '^deribit_',
        },
    }


def _coverage_by_prefix(df: pd.DataFrame) -> dict[str, Any]:
    groups = {
        'macro': [c for c in df.columns if c.startswith('macro_')],
        'defillama': [c for c in df.columns if c.startswith('dl_') or c.startswith('feature_dl_')],
        'yfinance': [c for c in df.columns if c.startswith('yf_')],
        'deribit': [c for c in df.columns if c.startswith('deribit_')],
        'binance_core': [c for c in ['open', 'high', 'low', 'close', 'volume'] if c in df.columns],
    }
    out: dict[str, Any] = {}
    for name, cols in groups.items():
        if not cols:
            out[name] = {'column_count': 0, 'mean_coverage': None}
        else:
            out[name] = {'column_count': len(cols), 'mean_coverage': float(df[cols].notna().mean().mean())}
    return out



_GOLD70L_FORBIDDEN_ALPHA_PATTERNS = (
    "deribit_opt_atm_iv",
    "deribit_opt_skew",
    "deribit_opt_gamma",
    "deribit_opt_flow",
    "signal_",
    "target_",
    "label_",
    "regime_",
    "zscore_",
)


def _detect_forbidden_gold_alpha_columns(columns: Iterable[str]) -> list[str]:
    out: list[str] = []
    for col in columns:
        name = str(col)
        if any(name.startswith(pattern) for pattern in _GOLD70L_FORBIDDEN_ALPHA_PATTERNS):
            out.append(name)
    return sorted(set(out))


def _gold70l_manifest_patch(manifest_path: Path, *, require_deribit_history: bool, clean_gold_policy: dict[str, Any]) -> None:
    manifest = _read_json_if_exists(manifest_path)
    if manifest is None:
        return
    columns = manifest.get("columns", []) or []
    forbidden = _detect_forbidden_gold_alpha_columns(columns)
    source_files = [str(p) for p in (manifest.get("source_files", []) or [])]
    has_deribit_hist = any("silver_deribit_options_history_merged_" in p for p in source_files) or any(str(c).startswith("deribit_opt_hist_") for c in columns)
    if require_deribit_history and not has_deribit_hist:
        raise GlobalExportError(
            "Sprint70L require_deribit_history=True mais aucune colonne/fichier Deribit options historique simple n'a été détecté dans le Gold."
        )
    if forbidden:
        raise GlobalExportError(
            "Sprint70L Gold propre interdit les colonnes alpha/features avancées à ce stade: " + ", ".join(forbidden[:50])
        )
    manifest["schema_version"] = "gold_global_clean_multisource_v70l"
    manifest["gold_policy"] = {
        "sprint": "70L",
        "name": "Gold final multi-source propre",
        "pit_safe_required": True,
        "alpha_feature_engineering_allowed": False,
        "deribit_historical_options_mode": "simple_source_faithful_aggregates_only",
        "require_deribit_history": bool(require_deribit_history),
        "forbidden_alpha_columns": list(_GOLD70L_FORBIDDEN_ALPHA_PATTERNS),
        **clean_gold_policy,
    }
    suffix_cols = _gold_forbidden_suffix_columns(columns)
    if suffix_cols:
        raise GlobalExportError(
            "Sprint70M3 Gold propre interdit les colonnes techniques suffixées _x/_y: " + ", ".join(suffix_cols[:50])
        )
    manifest["gold70l_validation"] = {
        "forbidden_alpha_column_count": len(forbidden),
        "forbidden_alpha_columns": forbidden,
        "forbidden_suffix_column_count": len(suffix_cols),
        "forbidden_suffix_columns": suffix_cols,
        "has_deribit_historical_options_simple": bool(has_deribit_hist),
        "source_file_priority": "silver_deribit_options_history_merged > silver_deribit_merged > dune > yfinance > defillama > base",
        "schema_clean_status": "passed_no_x_y_suffix_columns",
        "status": "passed",
    }
    _atomic_write_json(manifest, manifest_path)


def export_clean_multisource_gold(
    *,
    symbol: str,
    interval: str,
    start: str,
    end: str,
    silver_root: str | Path = "data_silver_all_deribit_options",
    gold_root: str | Path = "data_gold",
    overwrite: bool = False,
    governance_root: str | Path = "config/feature_governance",
    enforce_feature_registry: bool = True,
    fail_on_unregistered_feature: bool = True,
    fail_on_non_pit_source: bool = True,
    write_mode: str = "single-file",
    use_cache: bool = True,
    require_deribit_history: bool = False,
) -> GlobalExportResult:
    """Sprint 70L: export final multi-source propre, PIT-safe, sans alpha avancé.

    This wraps the regular Gold exporter with a stricter institutional policy:
    final monthly Silver candidates prefer the 70K/70K2 simple Deribit historical
    options merge, PIT/non-PIT registry checks can be enforced, and alpha-like
    columns are blocked so feature engineering stays in a later Research Lab.
    """
    result = export_global_gold(
        symbol=symbol,
        interval=interval,
        start=start,
        end=end,
        silver_root=silver_root,
        gold_root=gold_root,
        overwrite=overwrite,
        governance_root=governance_root,
        enforce_feature_registry=enforce_feature_registry,
        fail_on_unregistered_feature=fail_on_unregistered_feature,
        fail_on_non_pit_source=fail_on_non_pit_source,
        write_mode=write_mode,
        use_cache=use_cache,
    )
    _gold70l_manifest_patch(
        Path(result.manifest_path),
        require_deribit_history=require_deribit_history,
        clean_gold_policy={
            "silver_root": str(silver_root),
            "gold_root": str(gold_root),
            "write_mode": write_mode,
        },
    )
    return result



def _metadata_rules_contract(governance_root: str | Path, *, enforce: bool = False) -> dict[str, Any]:
    rules_path = Path(governance_root) / "metadata_rules.yml"
    try:
        rules = load_metadata_rules(rules_path)
        result = validate_metadata_rules(rules, gold_clean=True)
        if result.get("status") == "passed":
            result["execution_engine_plan"] = build_execution_plan(rules, gold_clean=True).to_dict()
    except Exception as exc:
        result = {
            "policy_version": "metadata_execution_engine_v71b",
            "rules_path": str(rules_path),
            "rule_count": 0,
            "status": "failed",
            "errors": [str(exc)],
            "execution_order": [],
        }
    result["rules_path"] = str(rules_path)
    result["enforced"] = bool(enforce)
    if enforce and result.get("status") != "passed":
        raise GlobalExportError("Metadata rules PIT/DAG contract failed: " + "; ".join(result.get("errors", [])[:10]))
    return result

def export_global_gold(
    *,
    symbol: str,
    interval: str,
    start: str,
    end: str,
    silver_root: str | Path = 'data_silver_all',
    gold_root: str | Path = 'data_gold',
    overwrite: bool = False,
    governance_root: str | Path = 'config/feature_governance',
    enforce_feature_registry: bool = False,
    fail_on_unregistered_feature: bool = False,
    fail_on_non_pit_source: bool = False,
    write_mode: str = "single-file",
    use_cache: bool = True,
) -> GlobalExportResult:
    started = time.perf_counter()
    symbol = symbol.upper()
    silver_root = Path(silver_root)
    gold_root = Path(gold_root)
    s = pd.Timestamp(start, tz='UTC')
    e = pd.Timestamp(end, tz='UTC')
    date_tokens = _date_tokens_between(start, end)
    files, missing_tokens = _resolve_monthly_files(silver_root, symbol, interval, date_tokens)
    if not files:
        raise GlobalExportError(f'Aucun fichier Silver mensuel trouvé dans {silver_root} pour {symbol} {interval} {start}->{end}')
    if write_mode not in {'single-file', 'dataset'}:
        raise GlobalExportError(f'write_mode invalide: {write_mode}. Valeurs: single-file|dataset')

    out_name = f'gold_{symbol}_{interval}_{_safe_date(start)}_{_safe_date(end)}_all_sources.parquet'
    if write_mode == 'dataset':
        out_path = gold_root / symbol / interval / f'gold_{symbol}_{interval}_{_safe_date(start)}_{_safe_date(end)}_all_sources.dataset'
        manifest_path = out_path / '_manifest.json'
    else:
        out_path = gold_root / symbol / interval / out_name
        manifest_path = out_path.with_suffix('.manifest.json')

    dependencies = _dependency_graph(files, symbol=symbol, interval=interval, start=start, end=end, write_mode=write_mode)
    existing_manifest = _read_json_if_exists(manifest_path)
    if use_cache and not overwrite and _cache_is_valid(existing_manifest, dependencies, out_path, write_mode):
        meta = existing_manifest or {}
        return GlobalExportResult(
            symbol=symbol,
            interval=interval,
            start=start,
            end=end,
            output_path=str(out_path),
            manifest_path=str(manifest_path),
            row_count=int(meta.get('row_count', 0)),
            column_count=int(meta.get('column_count', 0)),
            source_file_count=int(meta.get('source_file_count', 0)),
            duplicate_timestamp_count=int(meta.get('qa', {}).get('duplicate_timestamp_count', 0)),
            duration_sec=round(time.perf_counter() - started, 6),
            reused=True,
            write_mode=str(meta.get("write_mode", write_mode)),
            cache_hit=True,
        )

    if write_mode == "dataset":
        if out_path.exists() and (overwrite or not _cache_is_valid(existing_manifest, dependencies, out_path, write_mode)):
            shutil.rmtree(out_path)
        out_path.mkdir(parents=True, exist_ok=True)
        part_paths: list[str] = []
        row_count = 0
        all_columns: list[str] = []
        duplicate_count_before_drop = 0
        timestamp_min = None
        timestamp_max = None
        registry_audits: list[dict[str, Any]] = []
        temporal_contracts: list[dict[str, Any]] = []
        for path in files:
            part = _filter_prepare_part(path, s, e)
            if part.empty:
                continue
            part, part_schema_cleaning = _clean_gold_schema(part)
            part_temporal_contract = _gold_temporal_contract_qa(part)
            temporal_contracts.append(part_temporal_contract)
            part = part.sort_values("timestamp", kind="stable")
            duplicate_count_before_drop += int(part["timestamp"].duplicated().sum())
            part = part.drop_duplicates(subset=["timestamp"], keep="last").reset_index(drop=True)
            token = path.parent.parent.name + "-" + path.parent.name if len(path.parts) >= 2 else "part"
            part_out = out_path / f"part_{token}.parquet"
            _atomic_write_parquet(part, part_out)
            part_paths.append(str(part_out))
            row_count += int(len(part))
            for c in part.columns:
                if c not in all_columns:
                    all_columns.append(c)
            mn, mx = part["timestamp"].min(), part["timestamp"].max()
            timestamp_min = mn if timestamp_min is None or mn < timestamp_min else timestamp_min
            timestamp_max = mx if timestamp_max is None or mx > timestamp_max else timestamp_max
            registry_audits.append(audit_feature_registry(
                part_out, governance_root=governance_root, max_unregistered=500,
                enforce=enforce_feature_registry,
                fail_on_unregistered_feature=fail_on_unregistered_feature,
                fail_on_non_pit_source=fail_on_non_pit_source,
            ).to_dict())
        feature_registry_audit = _combine_feature_registry_audits(registry_audits)
        gold_governance_contract = _gold_governance_contract_qa(feature_registry_audit) if enforce_feature_registry else {
            "policy_version": "gold_governance_contract_v70m5",
            "status": "not_enforced",
        }
        metadata_rules_contract = _metadata_rules_contract(governance_root, enforce=enforce_feature_registry)
        manifest = {
            "storage_layer": "gold",
            "schema_version": "gold_global_v2_incremental",
            "source_layer": "silver",
            "symbol": symbol,
            "interval": interval,
            "time_contract": "[start, end)",
            "start": start,
            "end": end,
            "write_mode": write_mode,
            "row_count": row_count,
            "column_count": len(all_columns),
            "columns": all_columns,
            "timestamp_min": timestamp_min.isoformat() if timestamp_min is not None else None,
            "timestamp_max": timestamp_max.isoformat() if timestamp_max is not None else None,
            "source_file_count": len(files),
            "source_files": [str(p) for p in files],
            "part_files": part_paths,
            "missing_date_tokens": missing_tokens,
            "warmup_policy": default_warmup_policy(),
            "nan_policy": default_nan_policy(),
            "qa": {
                "duplicate_timestamp_count": duplicate_count_before_drop,
                "duplicate_timestamp_count_after_drop": None,
                "timestamp_monotonic_increasing": None,
            },
            "output_path": str(out_path),
            "manifest_path": str(manifest_path),
            "duration_sec": round(time.perf_counter() - started, 6),
            "feature_registry_audit": feature_registry_audit,
            "gold_governance_contract": gold_governance_contract,
            "metadata_rules_contract": metadata_rules_contract,
            "gold_schema_cleaning": {"policy_version": "gold_schema_clean_v70m3", "write_mode": "dataset", "forbidden_suffix_column_count": 0, "forbidden_suffix_columns": []},
            "gold_temporal_contract": {"policy_version": "gold_temporal_contract_v70m4", "write_mode": "dataset", "part_count": len(temporal_contracts), "status": "passed" if all(t.get("status") == "passed" for t in temporal_contracts) else "failed", "parts": temporal_contracts},
            "dependency_graph": dependencies,
            "dependency_signature": dependencies["dependency_signature"],
            "cache_policy": {"enabled": bool(use_cache), "rebuild_reason": "dependency_changed_or_overwrite"},
        }
        _atomic_write_json(manifest, manifest_path)
        return GlobalExportResult(
            symbol=symbol, interval=interval, start=start, end=end,
            output_path=str(out_path), manifest_path=str(manifest_path),
            row_count=row_count, column_count=len(all_columns), source_file_count=len(files),
            duplicate_timestamp_count=duplicate_count_before_drop,
            duration_sec=round(time.perf_counter() - started, 6), reused=False, write_mode=write_mode, cache_hit=False,
        )

    frames = []
    for path in files:
        frames.append(_filter_prepare_part(path, s, e))
    df = pd.concat(frames, ignore_index=True, sort=False)
    df = df.sort_values('timestamp', kind='stable')
    duplicate_count_before_drop = int(df['timestamp'].duplicated().sum())
    df = df.drop_duplicates(subset=['timestamp'], keep='last').reset_index(drop=True)
    df, gold_schema_cleaning = _clean_gold_schema(df)
    gold_temporal_contract = _gold_temporal_contract_qa(df)

    _atomic_write_parquet(df, out_path)
    feature_registry_audit = audit_feature_registry(
        out_path,
        governance_root=governance_root,
        max_unregistered=500,
        enforce=enforce_feature_registry,
        fail_on_unregistered_feature=fail_on_unregistered_feature,
        fail_on_non_pit_source=fail_on_non_pit_source,
    ).to_dict()
    gold_governance_contract = _gold_governance_contract_qa(feature_registry_audit) if enforce_feature_registry else {
        "policy_version": "gold_governance_contract_v70m5",
        "status": "not_enforced",
    }
    metadata_rules_contract = _metadata_rules_contract(governance_root, enforce=enforce_feature_registry)
    manifest = {
        'storage_layer': 'gold',
        'schema_version': 'gold_global_v2_incremental',
        'write_mode': write_mode,
        'source_layer': 'silver',
        'symbol': symbol,
        'interval': interval,
        'time_contract': '[start, end)',
        'start': start,
        'end': end,
        'row_count': int(len(df)),
        'column_count': int(len(df.columns)),
        'columns': list(df.columns),
        'timestamp_min': df['timestamp'].min().isoformat() if not df.empty else None,
        'timestamp_max': df['timestamp'].max().isoformat() if not df.empty else None,
        'source_file_count': len(files),
        'source_files': [str(p) for p in files],
        'missing_date_tokens': missing_tokens,
        'coverage_by_source_prefix': _coverage_by_prefix(df),
        'warmup_policy': default_warmup_policy(),
        'nan_policy': default_nan_policy(),
        'qa': {
            'timestamp_monotonic_increasing': bool(df['timestamp'].is_monotonic_increasing),
            'duplicate_timestamp_count': duplicate_count_before_drop,
            'duplicate_timestamp_count_after_drop': int(df['timestamp'].duplicated().sum()),
            'critical_null_counts': {c: int(df[c].isna().sum()) for c in ['timestamp', 'open', 'high', 'low', 'close', 'volume'] if c in df.columns},
            'forbidden_suffix_column_count': int(gold_schema_cleaning.get('forbidden_suffix_column_count', 0)),
            'forbidden_suffix_columns': list(gold_schema_cleaning.get('forbidden_suffix_columns', [])),
        },
        'gold_schema_cleaning': gold_schema_cleaning,
        'gold_temporal_contract': gold_temporal_contract,
        'output_path': str(out_path),
        'manifest_path': str(manifest_path),
        'duration_sec': round(time.perf_counter() - started, 6),
        'feature_registry_audit': feature_registry_audit,
        'gold_governance_contract': gold_governance_contract,
        'metadata_rules_contract': metadata_rules_contract,
        'dependency_graph': dependencies,
        'dependency_signature': dependencies['dependency_signature'],
        'cache_policy': {'enabled': bool(use_cache), 'rebuild_reason': 'dependency_changed_or_overwrite'},
    }
    _atomic_write_json(manifest, manifest_path)
    return GlobalExportResult(
        symbol=symbol,
        interval=interval,
        start=start,
        end=end,
        output_path=str(out_path),
        manifest_path=str(manifest_path),
        row_count=int(len(df)),
        column_count=int(len(df.columns)),
        source_file_count=len(files),
        duplicate_timestamp_count=duplicate_count_before_drop,
        duration_sec=round(time.perf_counter() - started, 6),
        reused=False,
        write_mode=write_mode,
        cache_hit=False,
    )
