from __future__ import annotations

import json
import os
import re
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Iterable

import pandas as pd

from meta_data_factory.governance.market_calendar import estimate_yfinance_available_at, yfinance_calendar_profile


class YFinanceSilverError(RuntimeError):
    pass


@dataclass(frozen=True)
class YFinanceSilverResult:
    symbol: str
    interval: str
    date_token: str
    output_path: str
    manifest_path: str
    row_count: int
    column_count: int
    tickers: list[str]
    negative_age_count: int
    duration_sec: float = 0.0
    reused: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _clean(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]+", "_", str(value).strip().lower()).strip("_") or "unknown"


def _ticker_calendar_semantics(ticker: str, *, availability_policy: str = "market_close_plus_delay", delay: str = "15m") -> dict[str, Any]:
    """Best-effort market-calendar metadata for manifest governance.

    Sprint 76C refines yfinance PIT semantics: daily bars are no longer made
    available at `timestamp + 1D` by default. They become causally available at
    local market close plus a small safety delay, then converted to UTC.
    """
    profile = yfinance_calendar_profile(ticker, policy=availability_policy, delay=delay).to_dict()
    profile["timestamp_semantics"] = "Yahoo daily bar timestamp normalized to UTC midnight for the observation date"
    profile["causal_refinement"] = "Sprint76C market_close_plus_delay; previous timestamp_plus_1D_conservative remains supported"
    profile["bronze_available_at_policy"] = availability_policy
    return profile

def _yfinance_nan_policy() -> dict[str, Any]:
    return {
        "policy_version": "nan_policy_v1",
        "allowed_nan_reasons": [
            "market_closed",
            "source_publication_lag",
            "ticker_history_starts_after_period_start",
            "asof_tolerance_expired",
        ],
        "critical_non_null_after_first_valid_observation": ["*_effective_available_at", "*_close"],
        "interpretation": "YFinance is daily market data joined to crypto intraday bars; nulls around weekends/holidays and before first causal availability are expected.",
    }


def _yfinance_warmup_policy() -> dict[str, Any]:
    return {
        "policy_version": "warmup_v1",
        "applies_to": "raw OHLCV join only in Sprint56.7; no derived yfinance rolling features yet",
        "warmup_required_bars": 0,
        "future_features": {
            "returns_1d": {"warmup_required_bars": 1},
            "momentum_7d": {"warmup_required_bars": 7},
            "momentum_30d": {"warmup_required_bars": 30},
            "rolling_corr_30d": {"warmup_required_bars": 30},
        },
    }


def _utc_ts(value: Any) -> pd.Timestamp:
    ts = pd.to_datetime(value, utc=True)
    if pd.isna(ts):
        raise YFinanceSilverError(f"Timestamp invalide: {value!r}")
    return ts


def _date_token_bounds(date_token: str) -> tuple[pd.Timestamp, pd.Timestamp]:
    try:
        start = pd.Timestamp(f"{date_token}-01", tz="UTC")
        end = start + pd.offsets.MonthBegin(1)
        return start, end
    except Exception as exc:
        raise YFinanceSilverError(f"date_token invalide {date_token!r}; attendu YYYY-MM") from exc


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


class YFinanceSilverIntegrator:
    """Causal/PIT-aware enrichment of an existing Binance Silver with yfinance rows.

    The integrator is intentionally isolated from the main SilverMergeEngine. It reads
    an already validated Binance Silver file and writes a separate enriched output, so
    Binance/Macro/DefiLlama outputs are not overwritten.
    """

    def __init__(
        self,
        *,
        binance_silver_root: str | Path = "data_silver",
        yfinance_root: str | Path = "data_bronze",
        output_root: str | Path = "data_silver_yfinance",
    ) -> None:
        self.binance_silver_root = Path(binance_silver_root)
        self.yfinance_root = Path(yfinance_root)
        self.output_root = Path(output_root)

    def _base_silver_path(self, symbol: str, interval: str, date_token: str) -> Path:
        """Resolve the input Silver file to enrich with YFinance.

        In the standalone mode the input is the canonical Binance/Macro file:
        ``silver_merged_SYMBOL_INTERVAL_YYYY-MM.parquet``.

        In the all-in-one mode, YFinance is applied after the isolated
        DefiLlama enrichment stage, whose file name is:
        ``silver_defillama_merged_SYMBOL_INTERVAL_YYYY-MM.parquet``.

        Accept both names so the YFinance integrator can enrich either the
        base Binance/Macro Silver or the DefiLlama-enriched intermediate
        Silver without copying/renaming files.
        """
        year, month = date_token.split("-")
        root = self.binance_silver_root / symbol.upper() / interval / year / month
        candidates = [
            root / f"silver_merged_{symbol.upper()}_{interval}_{date_token}.parquet",
            root / f"silver_defillama_merged_{symbol.upper()}_{interval}_{date_token}.parquet",
        ]
        for path in candidates:
            if path.exists():
                return path
        # Keep the canonical path in the error message for backward-compatible diagnostics.
        return candidates[0]

    def _output_path(self, symbol: str, interval: str, date_token: str) -> Path:
        year, month = date_token.split("-")
        return self.output_root / symbol.upper() / interval / year / month / f"silver_yfinance_merged_{symbol.upper()}_{interval}_{date_token}.parquet"

    def _load_base_silver(self, symbol: str, interval: str, date_token: str) -> pd.DataFrame:
        path = self._base_silver_path(symbol, interval, date_token)
        if not path.exists():
            raise YFinanceSilverError(f"Silver Binance introuvable: {path}")
        df = pd.read_parquet(path)
        if "timestamp" not in df.columns:
            raise YFinanceSilverError(f"Silver Binance sans colonne timestamp: {path}")
        out = df.copy()
        out["timestamp"] = pd.to_datetime(out["timestamp"], utc=True, errors="coerce")
        out = out.loc[out["timestamp"].notna()].copy()
        return out.sort_values("timestamp", kind="stable").reset_index(drop=True)

    def _ticker_path_candidates(self, ticker: str) -> list[str]:
        """Return compatible path-safe ticker variants.

        Sprint 56.2 stores Yahoo tickers with leading/trailing separators stripped
        (e.g. ^GSPC -> GSPC, GC=F -> GC_F). Early Sprint 56.3 tests and
        some intermediate raw layouts used a leading underscore form
        (e.g. ^GSPC -> _GSPC). Keep both forms readable so old tests/caches
        remain compatible while production Bronze keeps the cleaner path.
        """
        raw = str(ticker).strip()
        stripped = re.sub(r"[^A-Za-z0-9._-]+", "_", raw).strip("._-")
        unstripped = re.sub(r"[^A-Za-z0-9._-]+", "_", raw).strip(".")
        lower = re.sub(r"[^A-Za-z0-9_]+", "_", raw).strip("_")
        candidates = [stripped, unstripped, lower, raw]
        return [c for c in dict.fromkeys(candidates) if c]

    def _find_yfinance_files(self, ticker: str | None = None) -> list[Path]:
        roots = []
        if (self.yfinance_root / "yfinance").exists():
            roots.append(self.yfinance_root / "yfinance")
        if self.yfinance_root.name == "yfinance" and self.yfinance_root.exists():
            roots.append(self.yfinance_root)
        files: list[Path] = []
        for root in dict.fromkeys(roots):
            if ticker:
                for safe in self._ticker_path_candidates(ticker):
                    files.extend(root.glob(f"{safe}/**/yfinance_*.parquet"))
            else:
                files.extend(root.glob("**/yfinance_*.parquet"))
        return sorted(set(files))

    def _load_ticker(self, ticker: str, *, request_start: pd.Timestamp, request_end: pd.Timestamp, publication_lag: str, pit_as_of: pd.Timestamp, availability_policy: str = "market_close_plus_delay", market_delay: str = "15m") -> tuple[pd.DataFrame | None, dict[str, Any]]:
        paths = self._find_yfinance_files(ticker)
        diagnostics: dict[str, Any] = {"ticker": ticker, "available": False, "files": [str(p) for p in paths], "calendar_semantics": _ticker_calendar_semantics(ticker, availability_policy=availability_policy, delay=market_delay)}
        if not paths:
            diagnostics["reason"] = "no yfinance parquet found"
            return None, diagnostics
        frames = []
        for path in paths:
            try:
                part = pd.read_parquet(path)
            except Exception as exc:
                raise YFinanceSilverError(f"Lecture parquet yfinance impossible: {path}: {exc}") from exc
            if not part.empty:
                frames.append(part)
        if not frames:
            diagnostics["reason"] = "empty yfinance parquet files"
            return None, diagnostics
        raw = pd.concat(frames, ignore_index=True, sort=False)
        if "timestamp" not in raw.columns:
            diagnostics["reason"] = "missing timestamp"
            return None, diagnostics
        raw = raw.copy()
        if "ticker" in raw.columns:
            raw = raw.loc[raw["ticker"].astype(str) == str(ticker)].copy()
        raw["timestamp"] = pd.to_datetime(raw["timestamp"], utc=True, errors="coerce")
        if "available_at" in raw.columns:
            raw["yf_available_at_raw"] = pd.to_datetime(raw["available_at"], utc=True, errors="coerce")
        else:
            raw["yf_available_at_raw"] = raw["timestamp"]
        if "published_at" in raw.columns:
            raw["yf_published_at"] = pd.to_datetime(raw["published_at"], utc=True, errors="coerce")
        else:
            raw["yf_published_at"] = raw["timestamp"]
        lag = pd.Timedelta(publication_lag or "0s")
        if lag < pd.Timedelta(0):
            raise YFinanceSilverError("yfinance_publication_lag négatif interdit")
        # Sprint 76C: compute effective availability from market microstructure
        # semantics rather than blindly trusting old Bronze timestamp+1D outputs.
        # This keeps PIT strict while avoiding fully empty yfinance joins on short
        # intraday crypto windows that end before midnight UTC.
        raw["yf_available_at_raw"] = estimate_yfinance_available_at(
            raw["timestamp"],
            ticker,
            policy=availability_policy,
            delay=market_delay,
        )
        raw["yf_effective_available_at"] = raw["yf_available_at_raw"] + lag
        raw["availability_policy"] = availability_policy
        raw = raw.loc[raw["timestamp"].notna() & raw["yf_effective_available_at"].notna()].copy()
        raw = raw.loc[(raw["yf_effective_available_at"] <= pit_as_of) & (raw["timestamp"] < request_end)].copy()
        raw = raw.loc[raw["timestamp"] >= request_start - pd.Timedelta(days=90)].copy()
        if raw.empty:
            diagnostics["reason"] = "no rows after time/pit filter"
            return None, diagnostics
        for col in ["open", "high", "low", "close", "adj_close", "volume"]:
            if col not in raw.columns:
                raw[col] = pd.NA
            raw[col] = pd.to_numeric(raw[col], errors="coerce")
        raw = raw.sort_values(["yf_effective_available_at", "timestamp"], kind="stable")
        raw = raw.drop_duplicates(subset=["yf_effective_available_at"], keep="last")
        diagnostics.update({
            "available": True,
            "row_count": int(len(raw)),
            "timestamp_min": raw["timestamp"].min().isoformat() if not raw.empty else None,
            "timestamp_max": raw["timestamp"].max().isoformat() if not raw.empty else None,
            "effective_available_at_min": raw["yf_effective_available_at"].min().isoformat() if not raw.empty else None,
            "effective_available_at_max": raw["yf_effective_available_at"].max().isoformat() if not raw.empty else None,
            "publication_lag": str(publication_lag),
            "availability_policy": availability_policy,
            "market_delay": market_delay,
        })
        return raw, diagnostics

    def merge_symbol_period(
        self,
        *,
        symbol: str,
        interval: str,
        date_token: str,
        tickers: Iterable[str],
        overwrite: bool = False,
        tolerance: str = "370D",
        publication_lag: str = "0s",
        pit_as_of_time: str | None = None,
        availability_policy: str = "market_close_plus_delay",
        market_delay: str = "15m",
    ) -> YFinanceSilverResult:
        started = time.perf_counter()
        symbol = symbol.upper()
        tickers_unique = list(dict.fromkeys(str(t).strip() for t in tickers if str(t).strip()))
        if not tickers_unique:
            raise YFinanceSilverError("Aucun ticker yfinance fourni pour le merge silver.")
        request_start, request_end = _date_token_bounds(date_token)
        pit_as_of = _utc_ts(pit_as_of_time) if pit_as_of_time else request_end
        out_path = self._output_path(symbol, interval, date_token)
        manifest_path = out_path.with_suffix(".manifest.json")
        if out_path.exists() and manifest_path.exists() and not overwrite:
            with manifest_path.open("r", encoding="utf-8") as f:
                meta = json.load(f)
            return YFinanceSilverResult(
                symbol=symbol,
                interval=interval,
                date_token=date_token,
                output_path=str(out_path),
                manifest_path=str(manifest_path),
                row_count=int(meta.get("row_count", 0)),
                column_count=int(meta.get("column_count", 0)),
                tickers=list(meta.get("tickers", tickers_unique)),
                negative_age_count=int(meta.get("diagnostics", {}).get("negative_age_count", 0)),
                duration_sec=round(time.perf_counter() - started, 6),
                reused=True,
            )
        base = self._load_base_silver(symbol, interval, date_token)
        out = base.copy()
        tolerance_delta = pd.Timedelta(tolerance) if tolerance is not None else None
        diagnostics: dict[str, Any] = {
            "source": "yfinance",
            "semantics": "backward merge_asof on yf_effective_available_at; no row can use a yfinance observation available after the crypto timestamp",
            "tolerance": str(tolerance),
            "publication_lag": str(publication_lag),
            "availability_policy": availability_policy,
            "market_delay": market_delay,
            "pit_as_of": pit_as_of.isoformat(),
            "tickers": {},
            "negative_age_count": 0,
        }
        total_negative = 0
        ticker_blocks: list[pd.DataFrame] = []
        base_timestamps = out[["timestamp"]].sort_values("timestamp", kind="stable")

        for ticker in tickers_unique:
            clean = _clean(ticker)
            source, diag = self._load_ticker(ticker, request_start=request_start, request_end=request_end, publication_lag=publication_lag, pit_as_of=pit_as_of, availability_policy=availability_policy, market_delay=market_delay)
            diagnostics["tickers"][ticker] = diag
            if source is None or source.empty:
                continue
            renamed = source.rename(columns={
                "timestamp": f"yf_{clean}_observation_timestamp",
                "open": f"yf_{clean}_open",
                "high": f"yf_{clean}_high",
                "low": f"yf_{clean}_low",
                "close": f"yf_{clean}_close",
                "adj_close": f"yf_{clean}_adj_close",
                "volume": f"yf_{clean}_volume",
                "yf_published_at": f"yf_{clean}_published_at",
                "yf_available_at_raw": f"yf_{clean}_available_at_raw",
                "yf_effective_available_at": f"yf_{clean}_effective_available_at",
                "availability_policy": f"yf_{clean}_availability_policy",
                "revision_policy": f"yf_{clean}_revision_policy",
            })
            keep = [c for c in [
                f"yf_{clean}_effective_available_at", f"yf_{clean}_published_at", f"yf_{clean}_available_at_raw",
                f"yf_{clean}_observation_timestamp", f"yf_{clean}_open", f"yf_{clean}_high", f"yf_{clean}_low",
                f"yf_{clean}_close", f"yf_{clean}_adj_close", f"yf_{clean}_volume",
                f"yf_{clean}_availability_policy", f"yf_{clean}_revision_policy",
            ] if c in renamed.columns]
            merged = pd.merge_asof(
                base_timestamps,
                renamed[keep].sort_values(f"yf_{clean}_effective_available_at", kind="stable"),
                left_on="timestamp",
                right_on=f"yf_{clean}_effective_available_at",
                direction="backward",
                tolerance=tolerance_delta,
            )

            # Build all new columns for this ticker in one block, then concatenate.
            # This avoids pandas DataFrame fragmentation caused by repeated
            # `out[col] = ...` inserts across many tickers.
            block = pd.DataFrame(index=out.index)
            for col in keep:
                if col == f"yf_{clean}_effective_available_at":
                    block[col] = pd.to_datetime(merged[col], utc=True, errors="coerce")
                elif col.endswith("_published_at") or col.endswith("_available_at_raw") or col.endswith("_observation_timestamp"):
                    block[col] = pd.to_datetime(merged[col], utc=True, errors="coerce")
                else:
                    block[col] = merged[col].to_numpy()

            eff_col = f"yf_{clean}_effective_available_at"
            obs_col = f"yf_{clean}_observation_timestamp"
            if eff_col in block.columns:
                block[f"yf_{clean}_age_seconds"] = (out["timestamp"] - block[eff_col]).dt.total_seconds()
                neg = int((pd.to_numeric(block[f"yf_{clean}_age_seconds"], errors="coerce") < 0).fillna(False).sum())
                total_negative += neg
                if neg:
                    raise YFinanceSilverError(f"yfinance {ticker}: merge non causal détecté (negative_age_count={neg})")
            if obs_col in block.columns:
                block[f"yf_{clean}_observation_age_seconds"] = (out["timestamp"] - block[obs_col]).dt.total_seconds()
            close_col = f"yf_{clean}_close"
            if close_col in block.columns:
                matched = int(pd.notna(block[close_col]).sum())
                diagnostics["tickers"][ticker].update({"matched_rows": matched, "coverage": float(matched / max(len(out), 1))})
            ticker_blocks.append(block)

        if ticker_blocks:
            out = pd.concat([out, *ticker_blocks], axis=1).copy()
        diagnostics["negative_age_count"] = int(total_negative)
        if total_negative:
            raise YFinanceSilverError(f"Merge yfinance non causal: negative_age_count={total_negative}")
        completeness = {
            "row_count": int(len(out)),
            "fully_nan_columns": [str(c) for c in out.columns if out[c].isna().all()],
            "nan_fraction_by_column": {str(c): float(out[c].isna().mean()) for c in out.columns},
            "policy": "Sprint76C diagnostic only; yfinance sparse/causal NaNs may be expected, fully-empty columns must be reviewed before ML eligibility",
        }
        _atomic_write_parquet(out, out_path)
        manifest = {
            "storage_layer": "silver",
            "schema_version": "v5+yfinance76C",
            "merge_version": "yfinance_silver_v2_market_calendar",
            "governance_version": "feature_governance_v1",
            "nan_policy": _yfinance_nan_policy(),
            "warmup_policy": _yfinance_warmup_policy(),
            "calendar_semantics": {ticker: _ticker_calendar_semantics(ticker, availability_policy=availability_policy, delay=market_delay) for ticker in tickers_unique},
            "symbol": symbol,
            "interval": interval,
            "date_token": date_token,
            "output_path": str(out_path),
            "row_count": int(len(out)),
            "column_count": int(len(out.columns)),
            "columns": list(out.columns),
            "timestamp_min": out["timestamp"].min().isoformat() if not out.empty else None,
            "timestamp_max": out["timestamp"].max().isoformat() if not out.empty else None,
            "tickers": tickers_unique,
            "diagnostics": diagnostics,
            "completeness": completeness,
        }
        _atomic_write_json(manifest, manifest_path)
        return YFinanceSilverResult(
            symbol=symbol,
            interval=interval,
            date_token=date_token,
            output_path=str(out_path),
            manifest_path=str(manifest_path),
            row_count=int(len(out)),
            column_count=int(len(out.columns)),
            tickers=tickers_unique,
            negative_age_count=int(total_negative),
            duration_sec=round(time.perf_counter() - started, 6),
            reused=False,
        )
