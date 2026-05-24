from __future__ import annotations

import json
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

import numpy as np
import pandas as pd


@dataclass(frozen=True)
class CrossExchangeFeatureResult:
    output_path: str
    manifest_path: str
    row_count: int
    column_count: int
    feature_columns: list[str]
    status: str
    duration_sec: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "output_path": self.output_path,
            "manifest_path": self.manifest_path,
            "row_count": self.row_count,
            "column_count": self.column_count,
            "feature_columns": self.feature_columns,
            "status": self.status,
            "duration_sec": self.duration_sec,
        }


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str), encoding="utf-8")


def _atomic_write_parquet(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    df.to_parquet(tmp, index=False)
    tmp.replace(path)


def _read_table(path: str | Path) -> pd.DataFrame:
    p = Path(path)
    if p.suffix.lower() == ".csv":
        return pd.read_csv(p)
    return pd.read_parquet(p)


def _find_bronze_path(bronze_root: str | Path, symbol: str) -> Path:
    root = Path(bronze_root)
    candidates = [
        root / "dia_top_venues" / symbol.upper() / "bronze_dia_top_venues.parquet",
        root / "dia_top_venues" / symbol.upper() / "bronze_dia_top_venues.csv",
        root / "dia_top_venues" / "ALL" / "bronze_dia_top_venues.parquet",
        root / "dia_top_venues" / "ALL" / "bronze_dia_top_venues.csv",
    ]
    for c in candidates:
        if c.exists():
            return c
    matches = sorted((root / "dia_top_venues").rglob("bronze_dia_top_venues.*")) if (root / "dia_top_venues").exists() else []
    if matches:
        return matches[0]
    raise FileNotFoundError(f"Bronze dia_top_venues introuvable dans {root}")


def _price_col(df: pd.DataFrame) -> pd.Series:
    mid = pd.to_numeric(df.get("mid"), errors="coerce") if "mid" in df.columns else pd.Series(np.nan, index=df.index)
    price = pd.to_numeric(df.get("price"), errors="coerce") if "price" in df.columns else pd.Series(np.nan, index=df.index)
    return mid.where(mid.notna(), price)


def _safe_pct(num: pd.Series, den: pd.Series) -> pd.Series:
    den = pd.to_numeric(den, errors="coerce")
    num = pd.to_numeric(num, errors="coerce")
    return (num / den.replace(0, np.nan)) - 1.0


def _asof_attach_one_source(
    base: pd.DataFrame,
    src: pd.DataFrame,
    *,
    source_name: str,
    decision_col: str,
    tolerance: str | None,
) -> pd.DataFrame:
    if src.empty:
        base[f"_cx_{source_name}_price"] = np.nan
        base[f"_cx_{source_name}_available_at"] = pd.NaT
        return base
    keep = src[["available_at", "_cx_price"]].copy()
    keep = keep.dropna(subset=["available_at"]).sort_values("available_at", kind="stable")
    keep = keep.drop_duplicates(subset=["available_at"], keep="last")
    if keep.empty:
        base[f"_cx_{source_name}_price"] = np.nan
        base[f"_cx_{source_name}_available_at"] = pd.NaT
        return base
    right = keep.rename(columns={"available_at": f"_cx_{source_name}_available_at", "_cx_price": f"_cx_{source_name}_price"})
    kwargs: dict[str, Any] = {}
    if tolerance:
        kwargs["tolerance"] = pd.Timedelta(tolerance)
    merged = pd.merge_asof(
        base.sort_values(decision_col, kind="stable"),
        right.sort_values(f"_cx_{source_name}_available_at", kind="stable"),
        left_on=decision_col,
        right_on=f"_cx_{source_name}_available_at",
        direction="backward",
        **kwargs,
    )
    return merged.sort_index(kind="stable")


def add_cross_exchange_features(
    gold_df: pd.DataFrame,
    bronze_df: pd.DataFrame,
    *,
    symbol: str,
    top_venues: Iterable[str] = ("binance", "bybit", "okx", "coinbase"),
    tolerance: str | None = None,
    fragmentation_threshold_pct: float = 0.001,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Add PIT-safe cross-exchange consensus features to a Gold dataframe.

    This uses only rows whose `available_at` is <= the Gold decision timestamp via
    backward `merge_asof`. It deliberately outputs aggregated features, not one
    public column per venue, to avoid schema explosion.
    """
    if "timestamp" not in gold_df.columns:
        raise ValueError("gold_df doit contenir timestamp")
    out = gold_df.copy()
    decision_col = "decision_timestamp" if "decision_timestamp" in out.columns else "timestamp"
    out[decision_col] = pd.to_datetime(out[decision_col], utc=True, errors="coerce")
    out = out.sort_values(decision_col, kind="stable").reset_index(drop=True)

    bx = bronze_df.copy()
    if bx.empty:
        for c in [
            "feature_global_mid_price",
            "feature_exchange_dispersion_pct",
            "feature_binance_premium_vs_global_pct",
            "feature_price_consensus_count",
            "feature_market_fragmentation_flag",
            "feature_dia_vs_binance_basis_pct",
        ]:
            out[c] = np.nan
        out["feature_price_consensus_count"] = 0
        out["feature_market_fragmentation_flag"] = False
        return out, {"status": "empty_bronze", "venues_used": [], "dia_used": False}

    bx["available_at"] = pd.to_datetime(bx.get("available_at"), utc=True, errors="coerce")
    bx["_cx_price"] = _price_col(bx)
    bx["venue"] = bx.get("venue", pd.Series(index=bx.index, dtype=object)).astype(str).str.lower()
    bx["source_group"] = bx.get("source_group", pd.Series(index=bx.index, dtype=object)).astype(str).str.lower()
    bx["asset_norm"] = bx.get("asset", pd.Series(index=bx.index, dtype=object)).astype(str).str.upper().str.replace("/", "", regex=False).str.replace("-", "", regex=False)
    sym = symbol.upper().replace("/", "").replace("-", "")

    venues_used: list[str] = []
    work = out.copy()
    for venue in [v.lower() for v in top_venues]:
        src = bx[(bx["source_group"].eq("top_venue")) & (bx["venue"].eq(venue)) & (bx["asset_norm"].eq(sym))]
        if not src.empty:
            venues_used.append(venue)
        work = _asof_attach_one_source(work, src, source_name=venue, decision_col=decision_col, tolerance=tolerance)

    # DIA rows are optional. We accept exact asset match when present, otherwise the
    # latest DIA quotation available is kept as a broad reference context.
    dia = bx[bx["source_group"].eq("dia")].copy()
    if not dia.empty and dia["asset_norm"].eq(sym).any():
        dia = dia[dia["asset_norm"].eq(sym)]
    work = _asof_attach_one_source(work, dia, source_name="dia", decision_col=decision_col, tolerance=tolerance)

    price_cols = [f"_cx_{v}_price" for v in venues_used if f"_cx_{v}_price" in work.columns]
    if "_cx_dia_price" in work.columns:
        price_cols_with_dia = price_cols + ["_cx_dia_price"]
    else:
        price_cols_with_dia = price_cols

    prices = work[price_cols_with_dia].apply(pd.to_numeric, errors="coerce") if price_cols_with_dia else pd.DataFrame(index=work.index)
    global_mid = prices.mean(axis=1, skipna=True) if not prices.empty else pd.Series(np.nan, index=work.index)
    dispersion = prices.std(axis=1, skipna=True, ddof=0) / global_mid.replace(0, np.nan) if not prices.empty else pd.Series(np.nan, index=work.index)
    consensus_count = prices.notna().sum(axis=1) if not prices.empty else pd.Series(0, index=work.index)
    binance_price = pd.to_numeric(work.get("_cx_binance_price"), errors="coerce") if "_cx_binance_price" in work.columns else pd.Series(np.nan, index=work.index)
    dia_price = pd.to_numeric(work.get("_cx_dia_price"), errors="coerce") if "_cx_dia_price" in work.columns else pd.Series(np.nan, index=work.index)

    work["feature_global_mid_price"] = global_mid
    work["feature_exchange_dispersion_pct"] = dispersion
    work["feature_binance_premium_vs_global_pct"] = _safe_pct(binance_price, global_mid)
    work["feature_price_consensus_count"] = consensus_count.astype("int64")
    work["feature_market_fragmentation_flag"] = (dispersion > float(fragmentation_threshold_pct)).fillna(False)
    work["feature_dia_vs_binance_basis_pct"] = _safe_pct(dia_price, binance_price)

    internal_cols = [c for c in work.columns if c.startswith("_cx_")]
    work = work.drop(columns=internal_cols, errors="ignore")
    manifest = {
        "policy_version": "cross_exchange_context_v72e",
        "status": "passed",
        "symbol": symbol.upper(),
        "venues_requested": list(top_venues),
        "venues_used": venues_used,
        "dia_used": bool(not dia.empty),
        "feature_columns": [
            "feature_global_mid_price",
            "feature_exchange_dispersion_pct",
            "feature_binance_premium_vs_global_pct",
            "feature_price_consensus_count",
            "feature_market_fragmentation_flag",
            "feature_dia_vs_binance_basis_pct",
        ],
        "pit_merge": "backward_asof_available_at_lte_decision_timestamp",
        "tolerance": tolerance,
        "fragmentation_threshold_pct": fragmentation_threshold_pct,
        "consensus_count_max": int(work["feature_price_consensus_count"].max()) if len(work) else 0,
    }
    return work, manifest


def merge_cross_exchange_features_to_gold(
    *,
    gold_path: str | Path,
    bronze_root: str | Path = "data_bronze",
    bronze_path: str | Path | None = None,
    output_path: str | Path | None = None,
    symbol: str = "BTCUSDT",
    top_venues: Iterable[str] = ("binance", "bybit", "okx", "coinbase"),
    tolerance: str | None = None,
    fragmentation_threshold_pct: float = 0.001,
    enable_dia_experimental_features: bool = False,
    overwrite: bool = False,
) -> CrossExchangeFeatureResult:
    """Experimental DIA/cross-exchange feature writer.

    Sprint72E.4 disables this path by default for governed/production Gold.
    The DIA chartPoint semantics (MA120/MEDIR120/MAIR120) are not yet proven,
    so writing these columns requires an explicit opt-in flag.
    """
    if not enable_dia_experimental_features:
        raise RuntimeError(
            "DIA/cross-exchange feature merge is disabled for production Gold. "
            "Use --enable-dia-experimental-features only for sandbox diagnostics."
        )
    started = time.perf_counter()
    gold_p = Path(gold_path)
    if output_path is None:
        out_p = gold_p
    else:
        out_p = Path(output_path)
    if out_p.exists() and not overwrite and out_p != gold_p:
        raise FileExistsError(f"Output exists: {out_p}")
    bronze_p = Path(bronze_path) if bronze_path else _find_bronze_path(bronze_root, symbol)
    gold = _read_table(gold_p)
    bronze = _read_table(bronze_p)
    enriched, cx_manifest = add_cross_exchange_features(
        gold,
        bronze,
        symbol=symbol,
        top_venues=top_venues,
        tolerance=tolerance,
        fragmentation_threshold_pct=fragmentation_threshold_pct,
    )
    _atomic_write_parquet(enriched, out_p)
    manifest_path = out_p.with_suffix(".cross_exchange.manifest.json")
    manifest = {
        "schema_version": "cross_exchange_feature_layer_v72e_experimental",
        "gold_input_path": str(gold_p),
        "bronze_input_path": str(bronze_p),
        "output_path": str(out_p),
        "row_count": int(len(enriched)),
        "column_count": int(len(enriched.columns)),
        "cross_exchange_context": {**cx_manifest, "production_enabled": False, "experimental_only": True},
        "duration_sec": round(time.perf_counter() - started, 6),
    }
    _write_json(manifest_path, manifest)
    return CrossExchangeFeatureResult(
        output_path=str(out_p),
        manifest_path=str(manifest_path),
        row_count=int(len(enriched)),
        column_count=int(len(enriched.columns)),
        feature_columns=list(cx_manifest["feature_columns"]),
        status=str(cx_manifest.get("status", "passed")),
        duration_sec=round(time.perf_counter() - started, 6),
    )
