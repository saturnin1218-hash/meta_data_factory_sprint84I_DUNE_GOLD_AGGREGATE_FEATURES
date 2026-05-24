from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from meta_data_factory.sources.bybit import BYBIT_DATASETS


class BybitSilverError(RuntimeError):
    pass


@dataclass(frozen=True)
class BybitSilverMergeResult:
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


def _base_silver_path(root: str | Path, symbol: str, interval: str, date_token: str) -> Path:
    """Return the current partitioned Binance Silver path.

    The main pipeline now writes monthly Silver files using the layout:
        <root>/<SYMBOL>/<interval>/<YYYY>/<MM>/silver_merged_<SYMBOL>_<interval>_<YYYY-MM>.parquet

    A legacy fallback is intentionally kept for older local runs.
    """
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

    legacy = Path(root) / sym / interval / f"silver_{sym}_{interval}_{date_token}.parquet"
    return legacy


def _output_path(root: str | Path, symbol: str, interval: str, date_token: str) -> Path:
    """Return the partitioned output path for Silver enriched with Bybit."""
    sym = symbol.upper()
    year, month = date_token.split("-", 1)
    return (
        Path(root)
        / sym
        / interval
        / year
        / month
        / f"silver_merged_{sym}_{interval}_{date_token}_bybit.parquet"
    )


def _find_bybit_bronze_paths(bronze_root: str | Path, symbol: str, datasets: list[str], start: str | None = None, end: str | None = None) -> list[Path]:
    root = Path(bronze_root) / "bybit"
    paths: list[Path] = []
    for ds in datasets:
        for p in root.glob(f"{ds}/*/{symbol.upper()}/bybit_{ds}_*.parquet"):
            name = p.name
            if start and start not in name:
                # do not over-filter; date windows can be wider than month
                pass
            paths.append(p)
    return sorted(set(paths))


def _read_bronze(paths: list[Path], datasets: list[str]) -> pd.DataFrame:
    frames: list[pd.DataFrame] = []
    for p in paths:
        df = pd.read_parquet(p)
        if df.empty:
            continue
        ds = str(df["dataset"].iloc[0]) if "dataset" in df.columns and not df.empty else p.parts[-4]
        if ds not in datasets:
            continue
        ts_col = "available_at" if "available_at" in df.columns else "source_timestamp"
        df[ts_col] = pd.to_datetime(df[ts_col], utc=True, errors="coerce")
        df["source_timestamp"] = pd.to_datetime(df["source_timestamp"], utc=True, errors="coerce")
        keep = [ts_col, "source_timestamp"]
        rename: dict[str, str] = {ts_col: "bybit_available_at", "source_timestamp": f"bybit_{ds}_source_timestamp"}
        if ds == "open_interest_history" and "open_interest" in df.columns:
            keep.append("open_interest"); rename["open_interest"] = "bybit_open_interest"
        elif ds == "funding_history" and "funding_rate" in df.columns:
            keep.append("funding_rate"); rename["funding_rate"] = "bybit_funding_rate"
        elif ds == "premium_index_kline":
            for c in ["open", "high", "low", "close"]:
                if c in df.columns:
                    keep.append(c); rename[c] = f"bybit_premium_index_{c}"
        elif ds == "mark_price_kline":
            for c in ["open", "high", "low", "close"]:
                if c in df.columns:
                    keep.append(c); rename[c] = f"bybit_mark_price_{c}"
        else:
            continue
        slim = df[keep].rename(columns=rename).copy()
        slim = slim.dropna(subset=["bybit_available_at"]).sort_values("bybit_available_at")
        frames.append(slim)
    if not frames:
        return pd.DataFrame(columns=["bybit_available_at"])
    # outer-asof compatible: combine all by timestamp exactly first, because all datasets have different cadence.
    out = None
    for f in frames:
        if out is None:
            out = f
        else:
            out = pd.merge_asof(
                out.sort_values("bybit_available_at"),
                f.sort_values("bybit_available_at"),
                on="bybit_available_at",
                direction="backward",
                tolerance=pd.Timedelta("370D"),
            )
    return out.sort_values("bybit_available_at").reset_index(drop=True)


def merge_bybit_to_silver(
    *,
    symbol: str,
    interval: str,
    date_token: str,
    binance_silver_root: str | Path = "data_silver",
    bybit_bronze_root: str | Path = "data_bronze",
    output_root: str | Path = "data_silver_bybit",
    datasets: list[str] | None = None,
    tolerance: str = "8H",
    pit_as_of_time: str | None = None,
    overwrite: bool = False,
    reuse_silver: bool = False,
) -> BybitSilverMergeResult:
    started = time.perf_counter()
    sym = symbol.upper()
    ds_list = list(datasets or sorted(BYBIT_DATASETS))
    base = _base_silver_path(binance_silver_root, sym, interval, date_token)
    if not base.exists():
        raise FileNotFoundError(base)
    out = _output_path(output_root, sym, interval, date_token)
    manifest = out.with_suffix(".manifest.json")
    if out.exists() and manifest.exists() and reuse_silver and not overwrite:
        man = json.loads(manifest.read_text(encoding="utf-8"))
        return BybitSilverMergeResult(sym, interval, date_token, str(out), str(manifest), int(man.get("row_count", 0)), int(man.get("column_count", 0)), list(man.get("matched_columns", [])), int(man.get("negative_age_count", 0)), str(man.get("qa_status", "unknown")), round(time.perf_counter() - started, 6), True)

    base_df = pd.read_parquet(base)
    if base_df.empty:
        raise BybitSilverError(f"Silver source vide: {base}")
    time_col = "timestamp" if "timestamp" in base_df.columns else "open_time"
    if time_col not in base_df.columns:
        candidates = [c for c in base_df.columns if "timestamp" in c.lower() or "open_time" in c.lower()]
        if not candidates:
            raise BybitSilverError("Impossible d'identifier la colonne temps de la Silver source")
        time_col = candidates[0]
    base_df[time_col] = pd.to_datetime(base_df[time_col], utc=True, errors="coerce")
    paths = _find_bybit_bronze_paths(bybit_bronze_root, sym, ds_list)
    bybit_df = _read_bronze(paths, ds_list)
    if bybit_df.empty:
        merged = base_df.copy()
        matched_cols: list[str] = []
        negative_age_count = 0
    else:
        if pit_as_of_time:
            cutoff = pd.to_datetime(pit_as_of_time, utc=True)
            bybit_df = bybit_df[bybit_df["bybit_available_at"] <= cutoff].copy()
        merged = pd.merge_asof(
            base_df.sort_values(time_col),
            bybit_df.sort_values("bybit_available_at"),
            left_on=time_col,
            right_on="bybit_available_at",
            direction="backward",
            tolerance=pd.Timedelta(tolerance),
        )
        matched_cols = [c for c in merged.columns if c.startswith("bybit_")]
        negative_age_count = int((pd.to_datetime(merged.get("bybit_available_at"), utc=True, errors="coerce") > pd.to_datetime(merged[time_col], utc=True, errors="coerce")).sum()) if "bybit_available_at" in merged.columns else 0
    qa_status = "passed" if negative_age_count == 0 else "failed"
    _atomic_write_parquet(merged, out)
    manifest_payload = {
        "source": "bybit",
        "storage_layer": "silver_merge",
        "schema_version": "bybit_silver_merge_v1",
        "symbol": sym,
        "interval": interval,
        "date_token": date_token,
        "base_silver_path": str(base),
        "bybit_bronze_paths": [str(p) for p in paths],
        "output_path": str(out),
        "row_count": int(len(merged)),
        "column_count": int(len(merged.columns)),
        "matched_columns": matched_cols,
        "negative_age_count": negative_age_count,
        "qa_status": qa_status,
        "pit_semantics": {"merge_asof": "backward_only", "tolerance": tolerance, "anti_lookahead": "bybit_available_at <= base timestamp"},
        "created_at": _utc_now_iso(),
    }
    _atomic_write_json(manifest, manifest_payload)
    return BybitSilverMergeResult(sym, interval, date_token, str(out), str(manifest), int(len(merged)), int(len(merged.columns)), matched_cols, negative_age_count, qa_status, round(time.perf_counter() - started, 6), False)
