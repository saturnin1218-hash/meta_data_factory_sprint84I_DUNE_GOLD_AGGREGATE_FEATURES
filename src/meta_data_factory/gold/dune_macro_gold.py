from __future__ import annotations

import json
import os
import re
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Iterable

import pandas as pd


class DuneGoldAggregateError(RuntimeError):
    pass


@dataclass(frozen=True)
class DuneGoldAggregateResult:
    symbol: str
    interval: str
    date_token: str
    input_path: str
    output_path: str
    manifest_path: str
    row_count: int
    column_count: int
    metrics: list[str]
    feature_count: int
    duration_sec: float = 0.0
    reused: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _atomic_write_parquet(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp.parquet")
    df.to_parquet(tmp, index=False)
    os.replace(tmp, path)


def _atomic_write_json(payload: dict[str, Any], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2, sort_keys=True, default=str)
    os.replace(tmp, path)


def _clean(text: Any) -> str:
    s = str(text).strip().lower()
    s = re.sub(r"[^a-z0-9_]+", "_", s)
    return s.strip("_") or "unknown"


def _date_parts(date_token: str) -> tuple[str, str]:
    parts = str(date_token).split("-")
    if len(parts) != 2 or len(parts[0]) != 4 or len(parts[1]) != 2:
        raise DuneGoldAggregateError(f"date_token invalide {date_token!r}; attendu YYYY-MM")
    return parts[0], parts[1]


def _infer_metrics_from_columns(columns: Iterable[str]) -> list[str]:
    metrics: set[str] = set()
    for col in columns:
        if not (col.startswith("dune_") and col.endswith("_value")):
            continue
        body = col[len("dune_") : -len("_value")]
        # Known metric names may contain underscores. Infer by removing the trailing
        # entity/value label from the right. This fallback is intentionally broad;
        # explicit --metrics is preferred for production.
        for marker in (
            "_net_bridge_flow_usd",
            "_stablecoin_velocity",
            "_supply_usd",
            "_total_supply_usd",
            "_stress",
            "_value",
        ):
            if marker in body:
                metrics.add(body.split(marker)[0])
                break
    return sorted(metrics)


def _safe_numeric_frame(df: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
    if not cols:
        return pd.DataFrame(index=df.index)
    return df[cols].apply(pd.to_numeric, errors="coerce")


def _add_metric_aggregates(out: pd.DataFrame, silver: pd.DataFrame, metric: str, cols: list[str]) -> dict[str, Any]:
    prefix = f"gold_dune_{_clean(metric)}"
    values = _safe_numeric_frame(silver, cols)
    diagnostics: dict[str, Any] = {
        "metric": metric,
        "input_value_column_count": len(cols),
        "input_value_columns_sample": cols[:25],
    }
    if not cols:
        diagnostics["status"] = "no_value_columns"
        return diagnostics

    non_null_count = values.notna().sum(axis=1)
    coverage = non_null_count / max(len(cols), 1)
    filled = values.fillna(0.0)
    positive = values.where(values > 0, 0.0).fillna(0.0)
    negative = values.where(values < 0, 0.0).fillna(0.0)
    abs_values = values.abs()

    out[f"{prefix}_value_sum"] = filled.sum(axis=1)
    out[f"{prefix}_value_abs_sum"] = abs_values.fillna(0.0).sum(axis=1)
    out[f"{prefix}_value_positive_sum"] = positive.sum(axis=1)
    out[f"{prefix}_value_negative_sum"] = negative.sum(axis=1)
    out[f"{prefix}_value_mean"] = values.mean(axis=1, skipna=True)
    out[f"{prefix}_value_median"] = values.median(axis=1, skipna=True)
    out[f"{prefix}_value_max"] = values.max(axis=1, skipna=True)
    out[f"{prefix}_value_min"] = values.min(axis=1, skipna=True)
    out[f"{prefix}_value_max_abs"] = abs_values.max(axis=1, skipna=True)
    out[f"{prefix}_value_std"] = values.std(axis=1, skipna=True).fillna(0.0)
    out[f"{prefix}_non_null_count"] = non_null_count.astype("int64")
    out[f"{prefix}_coverage_pct"] = coverage.astype(float)

    # Concentration proxy: HHI on absolute flows/values. Useful for bridge/stablecoin
    # regimes because a shock concentrated on one chain is not the same as a broad move.
    abs_sum = abs_values.fillna(0.0).sum(axis=1)
    shares = abs_values.fillna(0.0).div(abs_sum.replace(0, pd.NA), axis=0)
    out[f"{prefix}_abs_hhi"] = (shares.pow(2).sum(axis=1)).fillna(0.0)

    diagnostics.update(
        {
            "status": "ok",
            "output_features": [c for c in out.columns if c.startswith(prefix)],
            "mean_coverage_pct": float(coverage.mean()) if len(coverage) else 0.0,
            "dead_input_columns": int((values.nunique(dropna=True) <= 1).sum()),
        }
    )
    return diagnostics


def _add_domain_composites(out: pd.DataFrame, metrics: list[str]) -> dict[str, Any]:
    """Create compact, model-friendly composites from per-metric aggregates."""
    diagnostics: dict[str, Any] = {"created": []}

    bridge_metrics = [m for m in metrics if "bridge" in m]
    if bridge_metrics:
        abs_cols = [f"gold_dune_{_clean(m)}_value_abs_sum" for m in bridge_metrics if f"gold_dune_{_clean(m)}_value_abs_sum" in out]
        net_cols = [f"gold_dune_{_clean(m)}_value_sum" for m in bridge_metrics if f"gold_dune_{_clean(m)}_value_sum" in out]
        hhi_cols = [f"gold_dune_{_clean(m)}_abs_hhi" for m in bridge_metrics if f"gold_dune_{_clean(m)}_abs_hhi" in out]
        if abs_cols:
            out["gold_dune_bridge_flow_abs_total"] = out[abs_cols].sum(axis=1)
            diagnostics["created"].append("gold_dune_bridge_flow_abs_total")
        if net_cols:
            out["gold_dune_bridge_flow_net_total"] = out[net_cols].sum(axis=1)
            diagnostics["created"].append("gold_dune_bridge_flow_net_total")
        if hhi_cols:
            out["gold_dune_bridge_flow_concentration_mean"] = out[hhi_cols].mean(axis=1)
            diagnostics["created"].append("gold_dune_bridge_flow_concentration_mean")

    stable_metrics = [m for m in metrics if "stablecoin" in m]
    if stable_metrics:
        mean_cols = [f"gold_dune_{_clean(m)}_value_mean" for m in stable_metrics if f"gold_dune_{_clean(m)}_value_mean" in out]
        sum_cols = [f"gold_dune_{_clean(m)}_value_sum" for m in stable_metrics if f"gold_dune_{_clean(m)}_value_sum" in out]
        cov_cols = [f"gold_dune_{_clean(m)}_coverage_pct" for m in stable_metrics if f"gold_dune_{_clean(m)}_coverage_pct" in out]
        if mean_cols:
            out["gold_dune_stablecoin_liquidity_mean"] = out[mean_cols].mean(axis=1)
            diagnostics["created"].append("gold_dune_stablecoin_liquidity_mean")
        if sum_cols:
            out["gold_dune_stablecoin_liquidity_sum"] = out[sum_cols].sum(axis=1)
            diagnostics["created"].append("gold_dune_stablecoin_liquidity_sum")
        if cov_cols:
            out["gold_dune_stablecoin_coverage_mean"] = out[cov_cols].mean(axis=1)
            diagnostics["created"].append("gold_dune_stablecoin_coverage_mean")

    defi_metrics = [m for m in metrics if "defi" in m or "lending" in m]
    if defi_metrics:
        max_cols = [f"gold_dune_{_clean(m)}_value_max" for m in defi_metrics if f"gold_dune_{_clean(m)}_value_max" in out]
        mean_cols = [f"gold_dune_{_clean(m)}_value_mean" for m in defi_metrics if f"gold_dune_{_clean(m)}_value_mean" in out]
        if max_cols:
            out["gold_dune_defi_stress_max"] = out[max_cols].max(axis=1)
            diagnostics["created"].append("gold_dune_defi_stress_max")
        if mean_cols:
            out["gold_dune_defi_stress_mean"] = out[mean_cols].mean(axis=1)
            diagnostics["created"].append("gold_dune_defi_stress_mean")

    return diagnostics


class DuneGoldAggregator:
    """Build a compact Gold Macro-Onchain layer from wide PIT-safe Dune Silver.

    Silver keeps all entity-level columns. Gold intentionally condenses them into
    robust aggregate signals suitable for ML/regime models.
    """

    def __init__(
        self,
        *,
        silver_dune_root: str | Path = "data_silver_dune",
        output_root: str | Path = "data_gold_dune",
    ) -> None:
        self.silver_dune_root = Path(silver_dune_root)
        self.output_root = Path(output_root)

    def _input_path(self, symbol: str, interval: str, date_token: str) -> Path:
        year, month = _date_parts(date_token)
        return self.silver_dune_root / symbol.upper() / interval / year / month / f"silver_dune_merged_{symbol.upper()}_{interval}_{date_token}.parquet"

    def _output_path(self, symbol: str, interval: str, date_token: str) -> Path:
        year, month = _date_parts(date_token)
        return self.output_root / symbol.upper() / interval / year / month / f"gold_dune_macro_{symbol.upper()}_{interval}_{date_token}.parquet"

    def _manifest_path(self, symbol: str, interval: str, date_token: str) -> Path:
        return self._output_path(symbol, interval, date_token).with_suffix(".manifest.json")

    def build_symbol_period(
        self,
        *,
        symbol: str,
        interval: str,
        date_token: str,
        metrics: list[str] | None = None,
        overwrite: bool = False,
        reuse_gold: bool = False,
        include_base_columns: bool = False,
    ) -> DuneGoldAggregateResult:
        started = time.perf_counter()
        input_path = self._input_path(symbol, interval, date_token)
        output_path = self._output_path(symbol, interval, date_token)
        manifest_path = self._manifest_path(symbol, interval, date_token)
        if reuse_gold and output_path.exists() and manifest_path.exists() and not overwrite:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            return DuneGoldAggregateResult(
                symbol=symbol.upper(), interval=interval, date_token=date_token,
                input_path=str(input_path), output_path=str(output_path), manifest_path=str(manifest_path),
                row_count=int(manifest.get("row_count", 0)), column_count=int(manifest.get("column_count", 0)),
                metrics=list(manifest.get("dune_gold", {}).get("metrics", metrics or [])),
                feature_count=int(manifest.get("dune_gold", {}).get("feature_count", 0)),
                duration_sec=0.0, reused=True,
            )
        if output_path.exists() and not overwrite:
            raise FileExistsError(f"Gold Dune existant: {output_path}. Utilise --overwrite ou --reuse-gold.")
        if not input_path.exists():
            raise DuneGoldAggregateError(f"Silver Dune introuvable: {input_path}")

        silver = pd.read_parquet(input_path)
        if "timestamp" not in silver.columns:
            raise DuneGoldAggregateError(f"Silver Dune sans timestamp: {input_path}")
        silver = silver.copy()
        silver["timestamp"] = pd.to_datetime(silver["timestamp"], utc=True, errors="coerce")
        silver = silver.loc[silver["timestamp"].notna()].sort_values("timestamp", kind="stable").reset_index(drop=True)
        if silver.empty:
            raise DuneGoldAggregateError(f"Silver Dune vide: {input_path}")

        metric_names = list(metrics or _infer_metrics_from_columns(silver.columns))
        out = pd.DataFrame({"timestamp": silver["timestamp"]})
        if include_base_columns:
            for col in ["open", "high", "low", "close", "volume", "close_time"]:
                if col in silver.columns:
                    out[col] = silver[col]

        metric_diagnostics: dict[str, Any] = {}
        for metric in metric_names:
            cols = sorted([c for c in silver.columns if c.startswith(f"dune_{metric}_") and c.endswith("_value")])
            metric_diagnostics[metric] = _add_metric_aggregates(out, silver, metric, cols)

        domain_diagnostics = _add_domain_composites(out, metric_names)
        feature_cols = [c for c in out.columns if c.startswith("gold_dune_")]
        _atomic_write_parquet(out, output_path)
        manifest = {
            "storage_layer": "gold",
            "source": "dune",
            "schema_version": "dune_gold_macro_v1",
            "symbol": symbol.upper(),
            "interval": interval,
            "date_token": date_token,
            "input_path": str(input_path),
            "output_path": str(output_path),
            "row_count": int(len(out)),
            "column_count": int(len(out.columns)),
            "columns": list(out.columns),
            "timestamp_min": out["timestamp"].min().isoformat() if len(out) else None,
            "timestamp_max": out["timestamp"].max().isoformat() if len(out) else None,
            "dune_gold": {
                "metrics": metric_names,
                "feature_count": len(feature_cols),
                "feature_columns": feature_cols,
                "aggregation_policy": "silver_wide_entity_features_to_compact_metric_and_domain_aggregates",
                "pit_policy": "inherits_pit_safe_dune_silver; no future rows are introduced",
                "metric_diagnostics": metric_diagnostics,
                "domain_diagnostics": domain_diagnostics,
            },
            "created_at": pd.Timestamp.utcnow().isoformat(),
        }
        _atomic_write_json(manifest, manifest_path)
        return DuneGoldAggregateResult(
            symbol=symbol.upper(), interval=interval, date_token=date_token,
            input_path=str(input_path), output_path=str(output_path), manifest_path=str(manifest_path),
            row_count=int(len(out)), column_count=int(len(out.columns)), metrics=metric_names,
            feature_count=len(feature_cols), duration_sec=round(time.perf_counter() - started, 6), reused=False,
        )
