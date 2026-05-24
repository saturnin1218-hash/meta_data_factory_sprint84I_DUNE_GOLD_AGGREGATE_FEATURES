from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd


SAFE_OKX_SILVER_DATASETS = {
    "open_interest_history_daily",
    "mark_price_history",
    "index_price_history",
}


class OKXSilverError(RuntimeError):
    pass


@dataclass(frozen=True)
class OKXSilverMergeResult:
    symbol: str
    interval: str
    date_token: str
    output_path: str
    manifest_path: str
    row_count: int
    column_count: int
    matched_columns: list[str]
    negative_age_count: int
    qa_status: str
    duration_sec: float = 0.0
    reused: bool = False

    def to_dict(self) -> dict[str, Any]:
        return self.__dict__.copy()


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _atomic_write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2, sort_keys=True, default=str)
    os.replace(tmp, path)


def _atomic_write_parquet(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp.parquet")
    df.to_parquet(tmp, index=False)
    os.replace(tmp, path)


def _force_ns_utc(series: pd.Series | Any) -> pd.Series:
    """Normalize pandas datetime-like values to datetime64[ns, UTC].

    Parquet readers may return OKX Bronze timestamps as datetime64[ms, UTC]
    while the Binance Silver base uses datetime64[ns, UTC]. pandas.merge_asof
    requires both keys to have exactly the same dtype.
    """
    return pd.to_datetime(series, utc=True, errors="coerce").astype("datetime64[ns, UTC]")


def _base_silver_path(root: str | Path, symbol: str, interval: str, date_token: str) -> Path:
    sym = symbol.upper()
    year, month = date_token.split("-", 1)
    partitioned = (
        Path(root)
        / sym
        / interval
        / year
        / month
        / f"silver_merged_{sym}_{interval}_{date_token}.parquet"
    )
    if partitioned.exists():
        return partitioned

    # Common enriched intermediates. This lets OKX merge on top of a Bybit-enriched Silver if desired.
    bybit_like = (
        Path(root)
        / sym
        / interval
        / year
        / month
        / f"silver_merged_{sym}_{interval}_{date_token}_bybit.parquet"
    )
    if bybit_like.exists():
        return bybit_like

    legacy = Path(root) / sym / interval / f"silver_{sym}_{interval}_{date_token}.parquet"
    return legacy


def _output_path(root: str | Path, symbol: str, interval: str, date_token: str) -> Path:
    sym = symbol.upper()
    year, month = date_token.split("-", 1)
    return (
        Path(root)
        / sym
        / interval
        / year
        / month
        / f"silver_merged_{sym}_{interval}_{date_token}_okx.parquet"
    )


def _candidate_key_values(symbol: str) -> list[str]:
    sym = symbol.upper()
    out = [sym]
    if sym.endswith("USDT") and "-" not in sym:
        out += [sym.replace("USDT", "-USDT-SWAP"), sym.replace("USDT", "-USDT")]
    if sym.endswith("-SWAP"):
        out += [sym.replace("-", "").replace("SWAP", ""), sym.replace("-SWAP", "")]
    return sorted(set(out))


def _find_okx_bronze_paths(bronze_root: str | Path, symbol: str, datasets: list[str]) -> list[Path]:
    root = Path(bronze_root) / "okx"
    paths: list[Path] = []
    key_values = _candidate_key_values(symbol)
    for ds in datasets:
        for p in root.glob(f"{ds}/**/okx_{ds}_*.parquet"):
            # Keep all if symbol cannot be inferred, otherwise prefer paths containing one candidate.
            p_str = str(p).upper()
            if any(k.upper() in p_str for k in key_values):
                paths.append(p)
            elif ds == "index_price_history" and any(k.replace("-SWAP", "").upper() in p_str for k in key_values):
                paths.append(p)
    return sorted(set(paths))


def _slim_okx_dataset(df: pd.DataFrame, dataset: str) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()
    if "okx_available_at" not in df.columns or "okx_source_timestamp" not in df.columns:
        return pd.DataFrame()

    df = df.copy()
    df["okx_available_at"] = _force_ns_utc(df["okx_available_at"])
    df["okx_source_timestamp"] = _force_ns_utc(df["okx_source_timestamp"])
    df = df.dropna(subset=["okx_available_at"]).sort_values("okx_available_at")

    keep = ["okx_available_at", "okx_source_timestamp"]
    rename = {
        "okx_available_at": f"okx_{dataset}_available_at",
        "okx_source_timestamp": f"okx_{dataset}_source_timestamp",
    }

    if dataset == "open_interest_history_daily":
        mapping = {
            "oi_contracts": "okx_oi_daily_contracts",
            "oi_ccy": "okx_oi_daily_ccy",
            "oi_usd": "okx_oi_daily_usd",
        }
        for src, dst in mapping.items():
            if src in df.columns:
                keep.append(src)
                rename[src] = dst
    elif dataset == "mark_price_history":
        for c in ["open", "high", "low", "close"]:
            if c in df.columns:
                keep.append(c)
                rename[c] = f"okx_mark_price_{c}"
    elif dataset == "index_price_history":
        for c in ["open", "high", "low", "close"]:
            if c in df.columns:
                keep.append(c)
                rename[c] = f"okx_index_price_{c}"
    else:
        return pd.DataFrame()

    out = df[keep].rename(columns=rename).copy()
    # Ensure one row per availability timestamp to avoid ambiguous asof matches.
    avail_col = f"okx_{dataset}_available_at"
    out = out.drop_duplicates(subset=[avail_col], keep="last").sort_values(avail_col)
    return out


def _read_okx_bronze(paths: list[Path], datasets: list[str]) -> dict[str, pd.DataFrame]:
    by_dataset: dict[str, list[pd.DataFrame]] = {d: [] for d in datasets}
    for p in paths:
        try:
            df = pd.read_parquet(p)
        except Exception:
            continue
        if df.empty:
            continue
        ds = str(df["okx_dataset"].iloc[0]) if "okx_dataset" in df.columns else None
        if ds not in datasets:
            # fallback from path
            parts = list(p.parts)
            if "okx" in parts:
                idx = parts.index("okx")
                ds = parts[idx + 1] if len(parts) > idx + 1 else ds
        if ds not in datasets:
            continue
        slim = _slim_okx_dataset(df, ds)
        if not slim.empty:
            by_dataset[ds].append(slim)

    out: dict[str, pd.DataFrame] = {}
    for ds, frames in by_dataset.items():
        if not frames:
            continue
        merged = pd.concat(frames, ignore_index=True)
        avail_col = f"okx_{ds}_available_at"
        merged = merged.drop_duplicates(subset=[avail_col], keep="last").sort_values(avail_col)
        out[ds] = merged.reset_index(drop=True)
    return out


def _infer_time_col(df: pd.DataFrame) -> str:
    for c in ["timestamp", "open_time"]:
        if c in df.columns:
            return c
    candidates = [c for c in df.columns if "timestamp" in c.lower() or "open_time" in c.lower()]
    if not candidates:
        raise OKXSilverError("Impossible d'identifier la colonne temps de la Silver source")
    return candidates[0]


def merge_okx_to_silver(
    *,
    symbol: str,
    interval: str,
    date_token: str,
    base_silver_root: str | Path = "data_silver",
    okx_bronze_root: str | Path = "data_bronze",
    output_root: str | Path = "data_silver_okx",
    datasets: list[str] | None = None,
    tolerance_intraday: str = "2H",
    tolerance_daily: str = "36H",
    pit_as_of_time: str | None = None,
    overwrite: bool = False,
    reuse_silver: bool = False,
) -> OKXSilverMergeResult:
    started = time.perf_counter()
    sym = symbol.upper()
    ds_list = list(datasets or ["open_interest_history_daily", "mark_price_history", "index_price_history"])
    unknown = sorted(set(ds_list) - SAFE_OKX_SILVER_DATASETS)
    if unknown:
        raise OKXSilverError(f"Datasets OKX non autorisés pour Silver SAFE: {unknown}. Autorisés: {sorted(SAFE_OKX_SILVER_DATASETS)}")

    base = _base_silver_path(base_silver_root, sym, interval, date_token)
    if not base.exists():
        raise FileNotFoundError(base)

    out = _output_path(output_root, sym, interval, date_token)
    manifest = out.with_suffix(".manifest.json")
    if out.exists() and manifest.exists() and reuse_silver and not overwrite:
        man = json.loads(manifest.read_text(encoding="utf-8"))
        return OKXSilverMergeResult(sym, interval, date_token, str(out), str(manifest), int(man.get("row_count", 0)), int(man.get("column_count", 0)), list(man.get("matched_columns", [])), int(man.get("negative_age_count", 0)), str(man.get("qa_status", "unknown")), round(time.perf_counter() - started, 6), True)

    base_df = pd.read_parquet(base)
    if base_df.empty:
        raise OKXSilverError(f"Silver source vide: {base}")
    time_col = _infer_time_col(base_df)
    base_df[time_col] = _force_ns_utc(base_df[time_col])
    merged = base_df.dropna(subset=[time_col]).sort_values(time_col).copy()

    paths = _find_okx_bronze_paths(okx_bronze_root, sym, ds_list)
    okx_frames = _read_okx_bronze(paths, ds_list)

    matched_cols: list[str] = []
    negative_age_count = 0
    merge_reports: dict[str, Any] = {}

    for ds in ds_list:
        frame = okx_frames.get(ds)
        if frame is None or frame.empty:
            merge_reports[ds] = {"status": "missing_or_empty", "matched_non_null_rows": 0}
            continue
        avail_col = f"okx_{ds}_available_at"
        if pit_as_of_time:
            cutoff = pd.to_datetime(pit_as_of_time, utc=True)
            frame = frame[frame[avail_col] <= cutoff].copy()
        if frame.empty:
            merge_reports[ds] = {"status": "empty_after_pit_as_of", "matched_non_null_rows": 0}
            continue
        tolerance = tolerance_daily if ds == "open_interest_history_daily" else tolerance_intraday
        # Force identical datetime precision before merge_asof.
        # This fixes pandas MergeError: datetime64[ns, UTC] vs datetime64[ms, UTC].
        merged[time_col] = _force_ns_utc(merged[time_col])
        frame[avail_col] = _force_ns_utc(frame[avail_col])
        frame = frame.dropna(subset=[avail_col]).sort_values(avail_col)
        before_cols = set(merged.columns)
        merged = pd.merge_asof(
            merged.dropna(subset=[time_col]).sort_values(time_col),
            frame,
            left_on=time_col,
            right_on=avail_col,
            direction="backward",
            tolerance=pd.Timedelta(str(tolerance).lower()),
        )
        new_cols = [c for c in merged.columns if c not in before_cols and c.startswith("okx_")]
        matched_cols.extend(new_cols)
        if avail_col in merged.columns:
            age_bad = _force_ns_utc(merged[avail_col]) > _force_ns_utc(merged[time_col])
            negative_age_count += int(age_bad.sum())
            non_null = int(merged[avail_col].notna().sum())
        else:
            non_null = 0
        merge_reports[ds] = {
            "status": "merged",
            "tolerance": tolerance,
            "matched_non_null_rows": non_null,
            "source_rows": int(len(frame)),
            "available_at_min": str(frame[avail_col].min()),
            "available_at_max": str(frame[avail_col].max()),
        }

    matched_cols = sorted(set(c for c in merged.columns if c.startswith("okx_")))
    qa_status = "passed" if negative_age_count == 0 else "failed"
    _atomic_write_parquet(merged, out)

    manifest_payload = {
        "source": "okx",
        "storage_layer": "silver_merge_safe",
        "schema_version": "okx_silver_merge_safe_v1",
        "sprint": "74C_okx_silver_merge_safe",
        "symbol": sym,
        "interval": interval,
        "date_token": date_token,
        "base_silver_path": str(base),
        "okx_bronze_paths": [str(p) for p in paths],
        "output_path": str(out),
        "row_count": int(len(merged)),
        "column_count": int(len(merged.columns)),
        "datasets": ds_list,
        "matched_columns": matched_cols,
        "negative_age_count": negative_age_count,
        "qa_status": qa_status,
        "merge_reports": merge_reports,
        "pit_semantics": {
            "merge_asof": "backward_only",
            "anti_lookahead": "okx_dataset_available_at <= base timestamp",
            "okx_open_interest_history_daily": {
                "history_mode": "true_range_daily",
                "safe_for_backfill": True,
                "tolerance": tolerance_daily,
            },
            "okx_mark_price_history": {
                "history_mode": "true_range_market_history",
                "safe_for_backfill": True,
                "tolerance": tolerance_intraday,
            },
            "okx_index_price_history": {
                "history_mode": "true_range_market_history",
                "safe_for_backfill": True,
                "tolerance": tolerance_intraday,
            },
            "excluded_from_safe_silver": [
                "funding_rate_history",
                "open_interest_history_intraday",
                "open_interest_volume",
                "long_short_account_ratio",
                "spot_taker_volume",
            ],
        },
        "created_at": _utc_now_iso(),
    }
    _atomic_write_json(manifest, manifest_payload)
    return OKXSilverMergeResult(sym, interval, date_token, str(out), str(manifest), int(len(merged)), int(len(merged.columns)), matched_cols, negative_age_count, qa_status, round(time.perf_counter() - started, 6), False)
