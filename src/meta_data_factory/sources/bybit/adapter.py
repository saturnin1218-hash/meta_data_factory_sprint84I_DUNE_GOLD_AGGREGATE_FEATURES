from __future__ import annotations

import hashlib
import json
import os
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import requests


BYBIT_BASE_URL = "https://api.bybit.com"
BYBIT_DATASETS = {
    "open_interest_history",
    "funding_history",
    "premium_index_kline",
    "mark_price_kline",
}
BYBIT_ENDPOINTS = {
    "open_interest_history": "/v5/market/open-interest",
    "funding_history": "/v5/market/funding/history",
    "premium_index_kline": "/v5/market/premium-index-price-kline",
    "mark_price_kline": "/v5/market/mark-price-kline",
}
BYBIT_KLINE_DATASETS = {"premium_index_kline", "mark_price_kline"}


class BybitError(RuntimeError):
    pass


@dataclass(frozen=True)
class BybitFetchResult:
    dataset: str
    category: str
    symbol: str
    raw_path: str
    row_count: int
    fetched_at: str
    status: str
    duration_sec: float = 0.0
    reused: bool = False

    def to_dict(self) -> dict[str, Any]:
        return self.__dict__.copy()


@dataclass(frozen=True)
class BybitBronzeResult:
    dataset: str
    category: str
    symbol: str
    output_path: str
    manifest_path: str
    row_count: int
    column_count: int
    timestamp_min: str | None
    timestamp_max: str | None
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


def _json_sha256(payload: Any) -> str:
    blob = json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(blob).hexdigest()


def _to_ms(date_or_ts: str | int | float) -> int:
    if isinstance(date_or_ts, (int, float)):
        return int(date_or_ts)
    value = str(date_or_ts).strip()
    if value.isdigit():
        return int(value)
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.astimezone(timezone.utc).timestamp() * 1000)


def _ms_to_iso(ms: Any) -> str | None:
    try:
        if ms is None or pd.isna(ms):
            return None
        return datetime.fromtimestamp(int(float(ms)) / 1000, tz=timezone.utc).isoformat()
    except Exception:
        return None


def _normalize_dataset(dataset: str) -> str:
    aliases = {
        "oi": "open_interest_history",
        "open_interest": "open_interest_history",
        "funding": "funding_history",
        "fundingRate": "funding_history",
        "premium": "premium_index_kline",
        "premiumIndexKline": "premium_index_kline",
        "mark": "mark_price_kline",
        "markPriceKline": "mark_price_kline",
    }
    ds = aliases.get(str(dataset).strip(), str(dataset).strip())
    if ds not in BYBIT_DATASETS:
        raise BybitError(f"Dataset Bybit inconnu: {dataset}. Choix: {sorted(BYBIT_DATASETS)}")
    return ds


def _raw_path(raw_root: str | Path, dataset: str, category: str, symbol: str, start: str, end: str) -> Path:
    return Path(raw_root) / "bybit" / dataset / category / symbol.upper() / f"bybit_{dataset}_{category}_{symbol.upper()}_{start}_{end}.json"


def _bronze_path(bronze_root: str | Path, dataset: str, category: str, symbol: str, start: str, end: str) -> Path:
    return Path(bronze_root) / "bybit" / dataset / category / symbol.upper() / f"bybit_{dataset}_{category}_{symbol.upper()}_{start}_{end}.parquet"


def _manifest_path(parquet_path: Path) -> Path:
    return parquet_path.with_suffix(".manifest.json")


def _bybit_get(endpoint: str, *, params: dict[str, Any], timeout: float = 30.0, session: requests.Session | None = None) -> dict[str, Any]:
    client = session or requests.Session()
    response = client.get(f"{BYBIT_BASE_URL}{endpoint}", params=params, timeout=timeout)
    try:
        payload = response.json()
    except Exception as exc:
        raise BybitError(f"Réponse Bybit non JSON endpoint={endpoint} status={response.status_code}") from exc
    if response.status_code != 200:
        raise BybitError(f"Erreur HTTP Bybit endpoint={endpoint} status={response.status_code} payload={payload}")
    if int(payload.get("retCode", -1)) != 0:
        raise BybitError(f"Erreur API Bybit endpoint={endpoint} retCode={payload.get('retCode')} retMsg={payload.get('retMsg')} payload={payload}")
    result = payload.get("result")
    if not isinstance(result, dict):
        raise BybitError(f"Réponse Bybit invalide endpoint={endpoint}: {payload}")
    return result


def _fetch_paginated(
    dataset: str,
    *,
    category: str,
    symbol: str,
    start_ms: int,
    end_ms: int,
    interval: str,
    limit: int,
    timeout: float,
    sleep_sec: float,
    session: requests.Session | None = None,
) -> tuple[list[Any], list[dict[str, Any]]]:
    endpoint = BYBIT_ENDPOINTS[dataset]
    client = session or requests.Session()
    rows: list[Any] = []
    calls: list[dict[str, Any]] = []

    if dataset == "funding_history":
        cursor_start = int(start_ms)
        while cursor_start < int(end_ms):
            params = {"category": category, "symbol": symbol.upper(), "startTime": cursor_start, "endTime": int(end_ms), "limit": int(limit)}
            result = _bybit_get(endpoint, params=params, timeout=timeout, session=client)
            batch = result.get("list", []) or []
            rows.extend(batch)
            calls.append({"endpoint": endpoint, "params": params, "row_count": len(batch)})
            if not batch:
                break
            timestamps = [int(x.get("fundingRateTimestamp")) for x in batch if isinstance(x, dict) and x.get("fundingRateTimestamp") is not None]
            if not timestamps:
                break
            next_start = max(timestamps) + 1
            if next_start <= cursor_start:
                break
            cursor_start = next_start
            if sleep_sec > 0:
                time.sleep(float(sleep_sec))
        return rows, calls

    cursor: str | None = None
    while True:
        params = {"category": category, "symbol": symbol.upper(), "startTime": int(start_ms), "endTime": int(end_ms), "limit": int(limit)}
        if dataset in BYBIT_KLINE_DATASETS:
            params["interval"] = str(interval)
            # Bybit kline endpoints page by moving the end timestamp backward because
            # the response list is reverse-sorted by startTime and has no cursor.
            params["end"] = params.pop("endTime")
            params["start"] = params.pop("startTime")
        else:
            oi_interval = {"1": "5min", "3": "5min", "5": "5min", "15": "15min", "30": "30min", "60": "1h", "120": "1h", "240": "4h", "D": "1d", "1h": "1h", "4h": "4h", "1d": "1d"}.get(str(interval), str(interval))
            params["intervalTime"] = oi_interval
            if cursor:
                params["cursor"] = cursor
        result = _bybit_get(endpoint, params=params, timeout=timeout, session=client)
        batch = result.get("list", []) or []
        rows.extend(batch)
        calls.append({"endpoint": endpoint, "params": params, "row_count": len(batch)})

        if dataset in BYBIT_KLINE_DATASETS:
            if not batch or len(batch) < int(limit):
                break
            starts = []
            for row in batch:
                try:
                    starts.append(int(row[0]))
                except Exception:
                    pass
            if not starts:
                break
            next_end = min(starts) - 1
            if next_end <= int(start_ms):
                break
            end_ms = next_end
        else:
            cursor = result.get("nextPageCursor")
            if not cursor:
                break
        if sleep_sec > 0:
            time.sleep(float(sleep_sec))
    return rows, calls


def fetch_bybit_dataset(
    dataset: str,
    *,
    category: str = "linear",
    symbol: str = "BTCUSDT",
    start: str,
    end: str,
    interval: str = "60",
    raw_root: str | Path = "data_raw",
    limit: int = 1000,
    timeout: float = 30.0,
    overwrite: bool = False,
    sleep_sec: float = 0.2,
    session: requests.Session | None = None,
) -> BybitFetchResult:
    started_perf = time.perf_counter()
    ds = _normalize_dataset(dataset)
    cat = str(category).strip().lower()
    sym = str(symbol).strip().upper()
    start_ms = _to_ms(start)
    end_ms = _to_ms(end)
    if end_ms <= start_ms:
        raise BybitError("end doit être strictement supérieur à start")
    if int(limit) < 1 or int(limit) > 1000:
        raise BybitError("limit Bybit doit être entre 1 et 1000")
    out = _raw_path(raw_root, ds, cat, sym, str(start), str(end))
    if out.exists() and not overwrite:
        with out.open("r", encoding="utf-8") as f:
            payload = json.load(f)
        return BybitFetchResult(
            dataset=ds,
            category=cat,
            symbol=sym,
            raw_path=str(out),
            row_count=int(len(payload.get("rows", []))),
            fetched_at=str(payload.get("fetched_at", "")),
            status="skipped_exists",
            duration_sec=round(time.perf_counter() - started_perf, 6),
            reused=True,
        )
    fetched_at = _utc_now_iso()
    rows, calls = _fetch_paginated(
        ds,
        category=cat,
        symbol=sym,
        start_ms=start_ms,
        end_ms=end_ms,
        interval=interval,
        limit=int(limit),
        timeout=timeout,
        sleep_sec=sleep_sec,
        session=session,
    )
    payload: dict[str, Any] = {
        "source": "bybit",
        "storage_layer": "raw",
        "schema_version": "bybit_raw_market_v1",
        "dataset": ds,
        "category": cat,
        "symbol": sym,
        "start": str(start),
        "end": str(end),
        "start_ms": start_ms,
        "end_ms": end_ms,
        "interval": str(interval),
        "limit": int(limit),
        "fetched_at": fetched_at,
        "available_at": fetched_at,
        "request": {"base_url": BYBIT_BASE_URL, "endpoint": BYBIT_ENDPOINTS[ds]},
        "calls": calls,
        "rows": rows,
    }
    payload["content_sha256"] = _json_sha256(payload)
    _atomic_write_json(out, payload)
    return BybitFetchResult(ds, cat, sym, str(out), len(rows), fetched_at, "ok", round(time.perf_counter() - started_perf, 6), False)


def _normalize_rows(payload: dict[str, Any]) -> pd.DataFrame:
    dataset = _normalize_dataset(payload.get("dataset", ""))
    rows = payload.get("rows", []) or []
    category = str(payload.get("category", "linear"))
    symbol = str(payload.get("symbol", "")).upper()
    fetched_at = str(payload.get("fetched_at") or payload.get("available_at") or _utc_now_iso())
    if not rows:
        base_cols = ["source", "dataset", "category", "symbol", "source_timestamp", "available_at", "published_at"]
        return pd.DataFrame(columns=base_cols)

    if dataset in BYBIT_KLINE_DATASETS:
        records: list[dict[str, Any]] = []
        for row in rows:
            if not isinstance(row, (list, tuple)) or len(row) < 5:
                continue
            records.append({
                "source": "bybit",
                "dataset": dataset,
                "category": category,
                "symbol": symbol,
                "source_timestamp": pd.to_datetime(int(row[0]), unit="ms", utc=True),
                "open": pd.to_numeric(row[1], errors="coerce"),
                "high": pd.to_numeric(row[2], errors="coerce"),
                "low": pd.to_numeric(row[3], errors="coerce"),
                "close": pd.to_numeric(row[4], errors="coerce"),
                "available_at": pd.to_datetime(int(row[0]), unit="ms", utc=True),
                "published_at": pd.to_datetime(int(row[0]), unit="ms", utc=True),
                "fetched_at": pd.to_datetime(fetched_at, utc=True),
            })
        df = pd.DataFrame(records)
    else:
        df = pd.DataFrame(rows)
        df["source"] = "bybit"
        df["dataset"] = dataset
        df["category"] = category
        df["symbol"] = symbol
        if dataset == "open_interest_history":
            if "timestamp" not in df.columns:
                raise BybitError("open_interest_history: colonne timestamp absente")
            df["source_timestamp"] = pd.to_datetime(pd.to_numeric(df["timestamp"], errors="coerce"), unit="ms", utc=True)
            df["open_interest"] = pd.to_numeric(df.get("openInterest"), errors="coerce")
            keep = ["source", "dataset", "category", "symbol", "source_timestamp", "open_interest"]
        elif dataset == "funding_history":
            if "fundingRateTimestamp" not in df.columns:
                raise BybitError("funding_history: colonne fundingRateTimestamp absente")
            df["source_timestamp"] = pd.to_datetime(pd.to_numeric(df["fundingRateTimestamp"], errors="coerce"), unit="ms", utc=True)
            df["funding_rate"] = pd.to_numeric(df.get("fundingRate"), errors="coerce")
            keep = ["source", "dataset", "category", "symbol", "source_timestamp", "funding_rate"]
        else:
            raise BybitError(f"Dataset non normalisable: {dataset}")
        df = df[keep].copy()
        df["available_at"] = df["source_timestamp"]
        df["published_at"] = df["source_timestamp"]
        df["fetched_at"] = pd.to_datetime(fetched_at, utc=True)

    df = df.dropna(subset=["source_timestamp"]).sort_values("source_timestamp").drop_duplicates(subset=["dataset", "category", "symbol", "source_timestamp"], keep="last").reset_index(drop=True)
    df["bybit_source_timestamp"] = df["source_timestamp"]
    df["bybit_available_at"] = df["available_at"]
    return df


def validate_bybit_bronze(df: pd.DataFrame, *, dataset: str) -> dict[str, Any]:
    ds = _normalize_dataset(dataset)
    required = {"source", "dataset", "category", "symbol", "source_timestamp", "available_at", "published_at", "fetched_at"}
    if ds == "open_interest_history":
        required.add("open_interest")
    elif ds == "funding_history":
        required.add("funding_rate")
    elif ds in BYBIT_KLINE_DATASETS:
        required.update({"open", "high", "low", "close"})
    missing = sorted(required - set(df.columns))
    negative_age_count = 0
    if not df.empty and {"source_timestamp", "available_at"}.issubset(df.columns):
        negative_age_count = int((pd.to_datetime(df["available_at"], utc=True) < pd.to_datetime(df["source_timestamp"], utc=True)).sum())
    null_ratio = {c: float(df[c].isna().mean()) for c in df.columns} if not df.empty else {}
    status = "passed" if not missing and negative_age_count == 0 else "failed"
    return {
        "status": status,
        "dataset": ds,
        "row_count": int(len(df)),
        "column_count": int(len(df.columns)),
        "missing_columns": missing,
        "negative_age_count": negative_age_count,
        "null_ratio": null_ratio,
        "timestamp_min": str(df["source_timestamp"].min()) if not df.empty and "source_timestamp" in df.columns else None,
        "timestamp_max": str(df["source_timestamp"].max()) if not df.empty and "source_timestamp" in df.columns else None,
    }


def write_bybit_bronze(
    raw_paths: list[str | Path],
    *,
    bronze_root: str | Path = "data_bronze",
    overwrite: bool = False,
    fail_on_qa_error: bool = True,
) -> list[BybitBronzeResult]:
    results: list[BybitBronzeResult] = []
    for raw_path in raw_paths:
        started_perf = time.perf_counter()
        path = Path(raw_path)
        if not path.exists():
            raise FileNotFoundError(path)
        with path.open("r", encoding="utf-8") as f:
            payload = json.load(f)
        ds = _normalize_dataset(payload.get("dataset", ""))
        cat = str(payload.get("category", "linear"))
        sym = str(payload.get("symbol", "")).upper()
        start = str(payload.get("start", "start"))
        end = str(payload.get("end", "end"))
        out = _bronze_path(bronze_root, ds, cat, sym, start, end)
        manifest = _manifest_path(out)
        if out.exists() and manifest.exists() and not overwrite:
            man = json.loads(manifest.read_text(encoding="utf-8"))
            results.append(BybitBronzeResult(ds, cat, sym, str(out), str(manifest), int(man.get("row_count", 0)), int(man.get("column_count", 0)), man.get("timestamp_min"), man.get("timestamp_max"), str(man.get("qa_status", "unknown")), round(time.perf_counter() - started_perf, 6), True))
            continue
        df = _normalize_rows(payload)
        qa = validate_bybit_bronze(df, dataset=ds)
        if qa["status"] != "passed" and fail_on_qa_error:
            raise BybitError(f"QA Bronze Bybit échouée pour {path}: {qa}")
        _atomic_write_parquet(df, out)
        manifest_payload = {
            "source": "bybit",
            "storage_layer": "bronze",
            "schema_version": "bybit_bronze_market_v1",
            "dataset": ds,
            "category": cat,
            "symbol": sym,
            "raw_path": str(path),
            "output_path": str(out),
            "row_count": int(len(df)),
            "column_count": int(len(df.columns)),
            "columns": list(df.columns),
            "dtypes": {c: str(t) for c, t in df.dtypes.items()},
            "timestamp_min": qa.get("timestamp_min"),
            "timestamp_max": qa.get("timestamp_max"),
            "qa_status": qa["status"],
            "qa": qa,
            "pit_semantics": {
                "merge_policy": "backward_asof_only",
                "source_timestamp": "event/candle open timestamp supplied by Bybit",
                "available_at": "source_timestamp for historical market public series; no forward availability",
                "negative_age_count_must_be_zero": True,
            },
            "created_at": _utc_now_iso(),
        }
        _atomic_write_json(manifest, manifest_payload)
        results.append(BybitBronzeResult(ds, cat, sym, str(out), str(manifest), int(len(df)), int(len(df.columns)), qa.get("timestamp_min"), qa.get("timestamp_max"), qa["status"], round(time.perf_counter() - started_perf, 6), False))
    return results


def run_bybit_e2e(
    *,
    datasets: list[str] | tuple[str, ...] = ("open_interest_history", "funding_history", "premium_index_kline", "mark_price_kline"),
    category: str = "linear",
    symbol: str = "BTCUSDT",
    start: str,
    end: str,
    interval: str = "60",
    raw_root: str | Path = "data_raw",
    bronze_root: str | Path = "data_bronze",
    limit: int = 1000,
    timeout: float = 30.0,
    overwrite: bool = False,
    sleep_sec: float = 0.2,
    fail_on_qa_error: bool = True,
) -> dict[str, Any]:
    fetch_results: list[BybitFetchResult] = []
    raw_paths: list[str] = []
    for dataset in datasets:
        r = fetch_bybit_dataset(dataset, category=category, symbol=symbol, start=start, end=end, interval=interval, raw_root=raw_root, limit=limit, timeout=timeout, overwrite=overwrite, sleep_sec=sleep_sec)
        fetch_results.append(r)
        raw_paths.append(r.raw_path)
    bronze_results = write_bybit_bronze(raw_paths, bronze_root=bronze_root, overwrite=overwrite, fail_on_qa_error=fail_on_qa_error)
    return {
        "status": "ok" if all(r.qa_status == "passed" for r in bronze_results) else "partial",
        "source": "bybit",
        "datasets": [_normalize_dataset(d) for d in datasets],
        "category": category,
        "symbol": symbol.upper(),
        "start": start,
        "end": end,
        "fetch": [r.to_dict() for r in fetch_results],
        "bronze": [r.to_dict() for r in bronze_results],
    }
