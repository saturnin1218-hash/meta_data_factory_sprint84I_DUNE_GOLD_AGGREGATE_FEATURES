from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from .config import load_dune_config, select_metrics
from .manifest import sha256_file, utc_now_iso, write_json
from .schemas import BRONZE_REQUIRED_COLUMNS, RAW_REQUIRED_COLUMNS, DuneMetricConfig


DUNE_BRONZE_SCHEMA_VERSION = "dune_bronze_v1"
DUNE_BRONZE_CACHE_POLICY_VERSION = "dune_bronze_cache_v3_economic_identity_window_append_only"


def _json_sha256(payload: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")).hexdigest()


def _safe_file_sha256(path: str | Path | None) -> str | None:
    if path in (None, ""):
        return None
    p = Path(path)
    if not p.exists():
        return None
    return sha256_file(p)


def _build_dune_bronze_fingerprint(
    metric_cfg: DuneMetricConfig,
    *,
    start: str,
    end: str,
    granularity: str,
    raw_path: str | Path,
    raw_manifest_path: str | Path,
    raw_manifest: dict[str, Any],
) -> dict[str, Any]:
    """Return the strict cache contract for a Dune Bronze partition.

    Sprint84E: Bronze reuse must be invalidated by any economically relevant
    change: SQL text, metric config, RAW payload, time window, granularity or
    schema/cache policy version. The fingerprint is intentionally stored as a
    structured manifest section so stale-cache reasons are auditable.
    """
    raw_sha256 = str(raw_manifest.get("raw_sha256") or "") or _safe_file_sha256(raw_path)
    components = {
        "cache_policy_version": DUNE_BRONZE_CACHE_POLICY_VERSION,
        "schema_version": DUNE_BRONZE_SCHEMA_VERSION,
        "source": "dune",
        "metric": metric_cfg.metric,
        "output_metrics": list(metric_cfg.output_metrics or (metric_cfg.metric,)),
        "start": start,
        "end": end,
        "granularity": granularity,
        "metric_config": metric_cfg.to_dict(),
        "sql_path": str(metric_cfg.sql_path),
        "sql_sha256": _safe_file_sha256(metric_cfg.sql_path),
        "raw_path": str(raw_path),
        "raw_sha256": raw_sha256,
        "raw_manifest_path": str(raw_manifest_path),
        "raw_manifest_sha256": _safe_file_sha256(raw_manifest_path),
        "raw_query_id": raw_manifest.get("query_id"),
        "raw_query_hash": raw_manifest.get("query_hash"),
        "raw_execution_id": raw_manifest.get("execution_id"),
        "publication_lag": raw_manifest.get("publication_lag") or metric_cfg.publication_lag,
        "tolerance": raw_manifest.get("tolerance") or metric_cfg.tolerance,
    }
    return {"hash": _json_sha256(components), "components": components}


def _fingerprint_mismatches(expected: dict[str, Any], existing: dict[str, Any]) -> list[str]:
    expected_components = expected.get("components", {}) if isinstance(expected, dict) else {}
    existing_components = existing.get("components", {}) if isinstance(existing, dict) else {}
    keys = sorted(set(expected_components) | set(existing_components))
    mismatches = [k for k in keys if expected_components.get(k) != existing_components.get(k)]
    if expected.get("hash") != existing.get("hash") and not mismatches:
        mismatches.append("hash")
    return mismatches


def _window_key(start: str, end: str, granularity: str) -> str:
    return f"{start}|{end}|{granularity}"


def _existing_window_fingerprint(manifest: dict[str, Any], *, start: str, end: str, granularity: str) -> dict[str, Any] | None:
    key = _window_key(start, end, granularity)
    windows = manifest.get("bronze_window_fingerprints")
    if isinstance(windows, dict):
        item = windows.get(key)
        if isinstance(item, dict) and isinstance(item.get("fingerprint"), dict):
            return item.get("fingerprint")
        return item if isinstance(item, dict) and item.get("hash") else None
    if isinstance(windows, list):
        for item in windows:
            if isinstance(item, dict) and item.get("window_key") == key:
                return item.get("fingerprint") if isinstance(item.get("fingerprint"), dict) else None
    return None


def _upsert_window_fingerprint(manifest: dict[str, Any], *, start: str, end: str, granularity: str, fingerprint: dict[str, Any], row_count: int) -> dict[str, Any]:
    windows = manifest.get("bronze_window_fingerprints")
    if not isinstance(windows, dict):
        windows = {}
    key = _window_key(start, end, granularity)
    windows[key] = {
        "window_key": key,
        "start": start,
        "end": end,
        "granularity": granularity,
        "fingerprint": fingerprint,
        "fingerprint_hash": fingerprint.get("hash"),
        "row_count_at_write": row_count,
        "updated_at": utc_now_iso(),
    }
    manifest["bronze_window_fingerprints"] = windows
    manifest["bronze_covered_windows"] = sorted(windows)
    return manifest


def _manifest_partition_contract_matches(expected: dict[str, Any], existing: dict[str, Any]) -> tuple[bool, list[str]]:
    # Sprint84G: start/end/raw_sha/raw_manifest_sha are window-scoped. They must
    # not invalidate a monthly append-only partition when adding a later window.
    ignored = {"start", "end", "raw_sha256", "raw_manifest_sha256", "raw_execution_id"}
    mismatches = [m for m in _fingerprint_mismatches(expected, existing) if m not in ignored]
    return (not mismatches), mismatches


# Sprint84H: Dune rows are not all uniquely identified by the same four columns.
# Route/protocol/event-token dimensions are part of the economic observation and
# must be preserved in RAW/Bronze de-duplication.
def _economic_identity_key(metric_cfg: DuneMetricConfig, df: pd.DataFrame) -> list[str]:
    configured = [c for c in (metric_cfg.economic_identity_key or ()) if c in df.columns]
    if configured:
        return configured
    # Always include the minimum PIT/economic coordinates when present.
    base = [c for c in ["timestamp", "metric_name", "granularity"] if c in df.columns]
    # Prefer explicit semantic dimensions from richer Dune SQL outputs.
    semantic_dims = [
        "chain",
        "asset",
        "source_chain",
        "destination_chain",
        "bridge",
        "protocol",
        "event_type",
        "token",
        "stablecoin",
        "direction",
        "counterparty",
        "wallet_label",
        "route",
    ]
    dims = [c for c in semantic_dims if c in df.columns and c not in base]
    key = base + dims
    # Legacy safety fallback.
    if len(key) <= 3:
        key = [c for c in ["timestamp", "metric_name", "chain", "asset", "granularity"] if c in df.columns]
    return key


def _deduplicate_by_economic_key(df: pd.DataFrame, metric_cfg: DuneMetricConfig) -> tuple[pd.DataFrame, list[str], int]:
    key_cols = _economic_identity_key(metric_cfg, df)
    if not key_cols:
        return df, key_cols, 0
    before = len(df)
    out = df.drop_duplicates(key_cols, keep="last").sort_values(key_cols, kind="stable").reset_index(drop=True)
    return out, key_cols, int(before - len(out))


class DuneBronzeError(RuntimeError):
    pass


@dataclass
class DuneBronzeResult:
    metric: str
    status: str
    bronze_path: str | None = None
    manifest_path: str | None = None
    row_count: int = 0
    skipped_reason: str | None = None
    errors: list[str] | None = None
    warnings: list[str] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "metric": self.metric,
            "status": self.status,
            "bronze_path": self.bronze_path,
            "manifest_path": self.manifest_path,
            "row_count": self.row_count,
            "skipped_reason": self.skipped_reason,
            "errors": self.errors or [],
            "warnings": self.warnings or [],
        }


def _date_token(start: str) -> str:
    return pd.Timestamp(start[:10]).strftime("%Y-%m")


def _raw_paths(raw_root: str | Path, metric: str, granularity: str, start: str) -> tuple[Path, Path]:
    token = _date_token(start)
    year, month = token.split("-")
    base = Path(raw_root) / "dune" / metric / granularity / year / month
    stem = f"dune_{metric}_{granularity}_{token}"
    return base / f"{stem}.json", base / f"{stem}.manifest.json"


def _bronze_paths(bronze_root: str | Path, metric: str, granularity: str, start: str) -> tuple[Path, Path]:
    token = _date_token(start)
    year, month = token.split("-")
    base = Path(bronze_root) / "dune" / metric / granularity / year / month
    stem = f"dune_{metric}_{granularity}_{token}"
    return base / f"{stem}.parquet", base / f"{stem}.manifest.json"


def _read_json(path: Path) -> dict[str, Any]:
    if not path.exists():
        raise DuneBronzeError(f"RAW Dune introuvable: {path}")
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise DuneBronzeError(f"RAW Dune JSON illisible: {path}: {exc}") from exc


def _parse_lag(value: str | None) -> pd.Timedelta:
    try:
        return pd.to_timedelta(value or "4h")
    except Exception as exc:
        raise DuneBronzeError(f"publication_lag Dune invalide: {value}") from exc


def _normalise_timestamp(series: pd.Series) -> pd.Series:
    ts = pd.to_datetime(series, utc=True, errors="coerce")
    return ts.dt.floor("s")


def _canonical_rows(raw_payload: dict[str, Any]) -> list[dict[str, Any]]:
    rows = raw_payload.get("rows")
    if rows is None and isinstance(raw_payload.get("result"), dict):
        rows = raw_payload["result"].get("rows")
    if rows is None:
        rows = raw_payload.get("data")
    if not isinstance(rows, list):
        raise DuneBronzeError("RAW Dune sans liste rows/data exploitable")
    return rows


def _default_asset_for_metric(metric: str, unit: str | None) -> str:
    m = str(metric or "").lower()
    if "btc" in m:
        return "BTC"
    if "eth" in m:
        return "ETH"
    if "stablecoin" in m:
        return "STABLECOINS"
    if unit:
        return str(unit).upper()
    return "ALL"


def _canonicalize_dune_raw_frame(
    df: pd.DataFrame,
    metric_cfg: DuneMetricConfig,
    *,
    granularity: str,
    warnings: list[str],
) -> pd.DataFrame:
    """Normalize heterogeneous Dune SQL outputs to the canonical Bronze schema.

    Sprint 78E: some valid Dune queries, especially placeholder or label-dependent
    flow queries, may return zero rows and therefore no columns in the JSON export.
    Other user queries may use common aliases such as block_time/date/amount. This
    function makes Bronze schema handling tolerant while preserving lineage.
    """
    out = df.copy()
    alias_map = {
        "block_time": "timestamp",
        "time": "timestamp",
        "date": "timestamp",
        "day": "timestamp",
        "hour": "timestamp",
        "metric": "metric_name",
        "name": "metric_name",
        "blockchain": "chain",
        "token": "asset",
        "symbol": "asset",
        "amount": "value",
        "amount_usd": "value",
        "netflow": "value",
        "net_flow": "value",
        "net_issuance": "value",
        "denom": "unit",
        "currency": "unit",
    }
    lower_to_original = {str(c).lower(): c for c in out.columns}
    for alias, canonical in alias_map.items():
        if canonical not in out.columns and alias in lower_to_original:
            out[canonical] = out[lower_to_original[alias]]
            warnings.append(f"RAW Dune alias normalisé: {lower_to_original[alias]} -> {canonical}")

    if out.empty:
        # Empty Dune outputs are valid for label-dependent flows (for example CEX
        # wallet sets with no matching rows) and for explicit placeholder SQL.
        for col in RAW_REQUIRED_COLUMNS:
            if col not in out.columns:
                out[col] = pd.Series(dtype="object")
        warnings.append("RAW Dune vide normalisé avec schéma canonique; métrique considérée sparse/available")
        return out

    fill_defaults = {
        "metric_name": metric_cfg.metric,
        "chain": "unknown",
        "asset": _default_asset_for_metric(metric_cfg.metric, metric_cfg.unit),
        "unit": metric_cfg.unit or "unknown",
        "granularity": granularity,
    }
    for col, value in fill_defaults.items():
        if col not in out.columns:
            out[col] = value
            warnings.append(f"RAW Dune colonne manquante remplie par défaut: {col}={value}")
    return out


def raw_to_bronze_frame(
    raw_payload: dict[str, Any],
    raw_manifest: dict[str, Any],
    metric_cfg: DuneMetricConfig,
    *,
    start: str,
    end: str,
    granularity: str | None = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    rows = _canonical_rows(raw_payload)
    df = pd.DataFrame(rows)
    errors: list[str] = []
    warnings: list[str] = []

    gran = granularity or str(raw_manifest.get("granularity") or metric_cfg.granularity)
    df = _canonicalize_dune_raw_frame(df, metric_cfg, granularity=gran, warnings=warnings)

    missing = sorted(RAW_REQUIRED_COLUMNS.difference(df.columns))
    if missing:
        raise DuneBronzeError(f"Colonnes RAW Dune manquantes pour {metric_cfg.metric}: {missing}")

    expected_metrics = set(metric_cfg.output_metrics or (metric_cfg.metric,))
    df = df.copy()
    df["timestamp"] = _normalise_timestamp(df["timestamp"])
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df["metric_name"] = df["metric_name"].astype(str)
    df["chain"] = df["chain"].astype(str)
    df["asset"] = df["asset"].astype(str)
    df["unit"] = df["unit"].astype(str)
    df["granularity"] = df["granularity"].astype(str)

    if df["timestamp"].isna().any():
        errors.append(f"timestamp invalide: {int(df['timestamp'].isna().sum())} lignes")
    if df["value"].isna().any():
        errors.append(f"value non numérique/NaN: {int(df['value'].isna().sum())} lignes")
    wrong_metric = df.loc[~df["metric_name"].isin(expected_metrics), "metric_name"].dropna().unique().tolist()
    if wrong_metric:
        errors.append(f"metric_name inattendu: {wrong_metric[:5]} attendu_un_de={sorted(expected_metrics)}")
    allowed_granularities = {gran}
    if gran in {"1h", "hour"}:
        allowed_granularities.update({"1h", "hour"})
    elif gran in {"1d", "day"}:
        allowed_granularities.update({"1d", "day"})
    elif gran == "4h":
        allowed_granularities.update({"4h"})
    wrong_gran = df.loc[~df["granularity"].isin(allowed_granularities), "granularity"].dropna().unique().tolist()
    if wrong_gran:
        errors.append(f"granularity inattendue: {wrong_gran[:5]} attendu={gran}")

    start_ts = pd.Timestamp(start, tz="UTC")
    end_ts = pd.Timestamp(end, tz="UTC")
    outside = ((df["timestamp"] < start_ts) | (df["timestamp"] >= end_ts)).sum()
    if outside:
        warnings.append(f"{int(outside)} lignes hors fenêtre [{start}, {end}) conservées pour traçabilité")

    identity_key_cols = _economic_identity_key(metric_cfg, df)
    dup_count_before_economic_dedup = int(df.duplicated(identity_key_cols).sum()) if identity_key_cols else 0
    if dup_count_before_economic_dedup:
        before_rows = len(df)
        df, identity_key_cols, deduped_raw_count = _deduplicate_by_economic_key(df, metric_cfg)
        warnings.append(
            f"{deduped_raw_count} doublons RAW/Bronze dédupliqués via economic_identity_key={identity_key_cols}"
        )
    else:
        deduped_raw_count = 0
    dup_count = int(df.duplicated(identity_key_cols).sum()) if identity_key_cols else 0
    if dup_count:
        errors.append(f"doublons Bronze sur economic_identity_key={identity_key_cols}: {dup_count}")

    executed_at_raw = raw_manifest.get("executed_at") or raw_manifest.get("execution_ended_at") or raw_manifest.get("submitted_at")
    executed_at = pd.to_datetime(executed_at_raw, utc=True, errors="coerce")
    if pd.isna(executed_at):
        errors.append(f"executed_at indisponible ou invalide dans manifest RAW: {executed_at_raw}")
        executed_at = pd.Timestamp.utcnow().tz_convert("UTC") if pd.Timestamp.utcnow().tzinfo else pd.Timestamp.utcnow().tz_localize("UTC")

    publication_lag = raw_manifest.get("publication_lag") or metric_cfg.publication_lag
    lag = _parse_lag(str(publication_lag))
    available_at = executed_at.floor("s")
    effective_available_at = (available_at + lag).floor("s")

    df["available_at"] = available_at
    df["effective_available_at"] = effective_available_at
    df["_dune_query_id"] = raw_manifest.get("query_id") or metric_cfg.query_id or 0
    df["_dune_execution_id"] = str(raw_manifest.get("execution_id") or "")
    df["_dune_query_hash"] = str(raw_manifest.get("query_hash") or "")
    df["_dune_executed_at"] = available_at
    df["_dune_publication_lag"] = str(publication_lag)
    df["_dune_source"] = "dune"
    df["_dune_raw_sha256"] = str(raw_manifest.get("raw_sha256") or "")
    df["_dune_age_seconds"] = (df["timestamp"] - df["effective_available_at"]).dt.total_seconds()

    negative_age_count = int((df["_dune_age_seconds"] < 0).sum())
    # En Bronze, les valeurs historiques ont souvent timestamp < executed_at: ce n'est pas bloquant.
    # Le contrôle bloquant negative_age_count appartient au merge Silver, où timestamp décisionnel >= effective_available_at.
    if negative_age_count:
        warnings.append(f"Bronze contient {negative_age_count} lignes avec timestamp < effective_available_at; attendu pour backfill historique, contrôlé au merge Silver")

    if errors:
        raise DuneBronzeError("; ".join(errors))

    sort_cols = identity_key_cols or [c for c in ["timestamp", "metric_name", "chain", "asset", "granularity"] if c in df.columns]
    df = df.sort_values(sort_cols, kind="stable").reset_index(drop=True)
    columns = [c for c in BRONZE_REQUIRED_COLUMNS if c in df.columns] + [c for c in df.columns if c not in BRONZE_REQUIRED_COLUMNS]
    df = df[columns]
    diagnostics = {
        "errors": errors,
        "warnings": warnings,
        "row_count": int(len(df)),
        "timestamp_min": None if df.empty else df["timestamp"].min().isoformat(),
        "timestamp_max": None if df.empty else df["timestamp"].max().isoformat(),
        "duplicate_count": dup_count,
        "duplicate_count_before_economic_dedup": dup_count_before_economic_dedup,
        "deduplicated_raw_count": deduped_raw_count,
        "economic_identity_key": identity_key_cols,
        "negative_age_count_bronze_backfill_expected": negative_age_count,
        "null_value_count": int(df["value"].isna().sum()) if "value" in df else 0,
        "coverage_non_null_value": float(df["value"].notna().mean()) if len(df) else 0.0,
        "effective_available_at": effective_available_at.isoformat(),
    }
    return df, diagnostics


def write_dune_bronze_metric(
    metric_cfg: DuneMetricConfig,
    *,
    start: str,
    end: str,
    raw_root: str | Path = "data_raw",
    bronze_root: str | Path = "data_bronze",
    granularity: str | None = None,
    overwrite: bool = False,
    reuse_bronze: bool = False,
    append_only: bool = False,
) -> DuneBronzeResult:
    gran = granularity or metric_cfg.granularity
    raw_path, raw_manifest_path = _raw_paths(raw_root, metric_cfg.metric, gran, start)
    bronze_path, bronze_manifest_path = _bronze_paths(bronze_root, metric_cfg.metric, gran, start)

    # Sprint84E: strict Bronze cache. Even in reuse mode we read the RAW manifest
    # and recompute the full cache fingerprint before skipping a partition.
    raw_manifest = _read_json(raw_manifest_path)
    expected_fingerprint = _build_dune_bronze_fingerprint(
        metric_cfg,
        start=start,
        end=end,
        granularity=gran,
        raw_path=raw_path,
        raw_manifest_path=raw_manifest_path,
        raw_manifest=raw_manifest,
    )
    if reuse_bronze and bronze_path.exists() and bronze_manifest_path.exists() and not overwrite:
        manifest = _read_json(bronze_manifest_path)
        exact_window_fp = _existing_window_fingerprint(manifest, start=start, end=end, granularity=gran)
        if exact_window_fp is not None:
            mismatches = _fingerprint_mismatches(expected_fingerprint, exact_window_fp)
            if mismatches:
                raise DuneBronzeError(
                    "Cache Bronze Dune périmé/invalide pour "
                    f"{metric_cfg.metric}: window fingerprint mismatch sur {mismatches[:12]}. "
                    "Relance avec --overwrite après vérification, ou régénère RAW/Bronze."
                )
            row_count = int(manifest.get("row_count", 0))
            return DuneBronzeResult(metric=metric_cfg.metric, status="skipped_exists", bronze_path=str(bronze_path), manifest_path=str(bronze_manifest_path), row_count=row_count, skipped_reason="reuse_bronze_window_fingerprint_match")
        existing_fingerprint = manifest.get("bronze_fingerprint") or {"hash": manifest.get("bronze_fingerprint_hash"), "components": {}}
        contract_ok, mismatches = _manifest_partition_contract_matches(expected_fingerprint, existing_fingerprint)
        if mismatches and not append_only:
            raise DuneBronzeError(
                "Cache Bronze Dune périmé/invalide pour "
                f"{metric_cfg.metric}: fingerprint mismatch sur {mismatches[:12]}. "
                "Relance avec --overwrite après vérification, ou régénère RAW/Bronze."
            )
        if append_only and not contract_ok:
            raise DuneBronzeError(
                "Append-only Bronze Dune bloqué pour "
                f"{metric_cfg.metric}: contrat partition incompatible sur {mismatches[:12]}. "
                "Les différences start/end sont acceptées, mais pas les changements SQL/config/schema/granularity."
            )

    raw_payload = _read_json(raw_path)
    df, diagnostics = raw_to_bronze_frame(raw_payload, raw_manifest, metric_cfg, start=start, end=end, granularity=gran)

    append_metadata: dict[str, Any] = {"append_only": bool(append_only), "window_start": start, "window_end": end, "previous_row_count": 0, "new_raw_row_count": int(len(df)), "deduplicated_row_count": 0, "economic_identity_key": _economic_identity_key(metric_cfg, df)}
    if bronze_path.exists() and not overwrite:
        if not append_only:
            raise FileExistsError(f"Fichier Bronze existant: {bronze_path}. Utilise --overwrite, --reuse-bronze ou append_only=True.")
        try:
            previous = pd.read_parquet(bronze_path)
        except Exception as exc:
            raise DuneBronzeError(f"Append-only impossible: Bronze existant illisible {bronze_path}: {exc}") from exc
        append_metadata["previous_row_count"] = int(len(previous))
        combined = pd.concat([previous, df], ignore_index=True, sort=False)
        combined, key_cols, dropped = _deduplicate_by_economic_key(combined, metric_cfg)
        append_metadata["deduplicated_row_count"] = int(dropped)
        append_metadata["economic_identity_key"] = key_cols
        df = combined
        diagnostics["row_count"] = int(len(df))
        diagnostics["duplicate_count"] = int(df.duplicated(key_cols).sum()) if key_cols else 0
        diagnostics["economic_identity_key"] = key_cols
    bronze_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = bronze_path.with_suffix(bronze_path.suffix + ".tmp")
    df.to_parquet(tmp, index=False)
    tmp.replace(bronze_path)

    manifest = {
        "storage_layer": "bronze",
        "source": "dune",
        "schema_version": DUNE_BRONZE_SCHEMA_VERSION,
        "metric": metric_cfg.metric,
        "output_metrics": list(metric_cfg.output_metrics or (metric_cfg.metric,)),
        "granularity": gran,
        "start": start,
        "end": end,
        "row_count": int(len(df)),
        "columns": list(df.columns),
        "dtypes": {c: str(t) for c, t in df.dtypes.items()},
        "bronze_path": str(bronze_path),
        "bronze_sha256": sha256_file(bronze_path),
        "raw_path": str(raw_path),
        "raw_manifest_path": str(raw_manifest_path),
        "raw_sha256": raw_manifest.get("raw_sha256"),
        "query_id": raw_manifest.get("query_id") or metric_cfg.query_id,
        "execution_id": raw_manifest.get("execution_id"),
        "query_hash": raw_manifest.get("query_hash"),
        "executed_at": raw_manifest.get("executed_at"),
        "publication_lag": raw_manifest.get("publication_lag") or metric_cfg.publication_lag,
        "tolerance": raw_manifest.get("tolerance") or metric_cfg.tolerance,
        "available_at_policy": "available_at = raw.executed_at",
        "effective_available_at_policy": "effective_available_at = available_at + publication_lag",
        "bronze_cache_policy_version": DUNE_BRONZE_CACHE_POLICY_VERSION,
        "economic_identity_key": _economic_identity_key(metric_cfg, df),
        "append_only_write": append_metadata,
        "bronze_fingerprint_hash": expected_fingerprint["hash"],
        "bronze_fingerprint": expected_fingerprint,
        "bronze_cache_scope": "partition_contract_plus_window_fingerprints",
        "qa": diagnostics,
        "created_at": utc_now_iso(),
    }
    if bronze_manifest_path.exists() and append_only and not overwrite:
        previous_manifest = _read_json(bronze_manifest_path)
        previous_windows = previous_manifest.get("bronze_window_fingerprints")
        if isinstance(previous_windows, dict):
            manifest["bronze_window_fingerprints"] = previous_windows
    manifest = _upsert_window_fingerprint(manifest, start=start, end=end, granularity=gran, fingerprint=expected_fingerprint, row_count=int(len(df)))
    write_json(bronze_manifest_path, manifest, overwrite=True)
    return DuneBronzeResult(metric=metric_cfg.metric, status="written", bronze_path=str(bronze_path), manifest_path=str(bronze_manifest_path), row_count=int(len(df)), warnings=diagnostics.get("warnings", []))


def write_many_dune_bronze(
    metrics: list[str] | None,
    *,
    start: str,
    end: str,
    config_path: str | Path = "config/dune/dune_metrics.yml",
    raw_root: str | Path = "data_raw",
    bronze_root: str | Path = "data_bronze",
    granularity: str | None = None,
    overwrite: bool = False,
    reuse_bronze: bool = False,
    append_only: bool = False,
) -> list[DuneBronzeResult]:
    config = load_dune_config(config_path)
    selected = select_metrics(config, metrics)
    results: list[DuneBronzeResult] = []
    for metric_cfg in selected:
        results.append(write_dune_bronze_metric(metric_cfg, start=start, end=end, raw_root=raw_root, bronze_root=bronze_root, granularity=granularity, overwrite=overwrite, reuse_bronze=reuse_bronze, append_only=append_only))
    return results
