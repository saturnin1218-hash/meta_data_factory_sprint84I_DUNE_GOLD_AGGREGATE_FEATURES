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


OKX_BASE_URL = "https://www.okx.com"

OKX_DATASETS = {
    "open_interest_history",
    "open_interest_history_daily",
    "open_interest_volume",
    "long_short_account_ratio",
    "funding_rate_history",
    "mark_price_history",
    "index_price_history",
    "spot_taker_volume",
}

OKX_ENDPOINTS = {
    "open_interest_history": "/api/v5/rubik/stat/contracts/open-interest-history",
    "open_interest_history_daily": "/api/v5/rubik/stat/contracts/open-interest-history",
    "open_interest_volume": "/api/v5/rubik/stat/contracts/open-interest-volume",
    "long_short_account_ratio": "/api/v5/rubik/stat/contracts/long-short-account-ratio",
    "funding_rate_history": "/api/v5/public/funding-rate-history",
    "mark_price_history": "/api/v5/market/history-mark-price-candles",
    "index_price_history": "/api/v5/market/history-index-candles",
    "spot_taker_volume": "/api/v5/rubik/stat/taker-volume",
}

OKX_RUBIK_LATEST_DATASETS = {
    "open_interest_history",
    "open_interest_history_daily",
    "open_interest_history_daily",
    "open_interest_volume",
    "long_short_account_ratio",
    "spot_taker_volume",
}

OKX_ARRAY_COLUMNS = {
    "open_interest_history": ["ts", "oi_contracts", "oi_ccy", "oi_usd"],
    "open_interest_history_daily": ["ts", "oi_contracts", "oi_ccy", "oi_usd"],
    "open_interest_volume": ["ts", "oi_usd", "volume_usd"],
    "long_short_account_ratio": ["ts", "long_short_account_ratio"],
    "spot_taker_volume": ["ts", "sell_volume", "buy_volume"],
    "mark_price_history": ["ts", "open", "high", "low", "close", "confirm"],
    "index_price_history": ["ts", "open", "high", "low", "close", "confirm"],
}

OKX_NUMERIC_COLUMNS = {
    "open_interest_history": ["oi_contracts", "oi_ccy", "oi_usd"],
    "open_interest_history_daily": ["oi_contracts", "oi_ccy", "oi_usd"],
    "open_interest_volume": ["oi_usd", "volume_usd"],
    "long_short_account_ratio": ["long_short_account_ratio"],
    "spot_taker_volume": ["sell_volume", "buy_volume"],
    "mark_price_history": ["open", "high", "low", "close"],
    "index_price_history": ["open", "high", "low", "close"],
    "funding_rate_history": ["fundingRate", "realizedRate"],
}

PERIOD_TO_FREQ = {
    "5m": "5min",
    "15m": "15min",
    "30m": "30min",
    "1H": "1h",
    "4H": "4h",
    "1D": "1D",
}

PERIOD_TO_MS = {
    "5m": 5 * 60 * 1000,
    "15m": 15 * 60 * 1000,
    "30m": 30 * 60 * 1000,
    "1H": 60 * 60 * 1000,
    "4H": 4 * 60 * 60 * 1000,
    "1D": 24 * 60 * 60 * 1000,
}


class OKXError(RuntimeError):
    pass


@dataclass(frozen=True)
class OKXFetchResult:
    dataset: str
    inst_id: str | None
    ccy: str | None
    index_inst_id: str | None
    period: str | None
    mode: str
    raw_path: str
    row_count: int
    fetched_at: str
    status: str
    duration_sec: float = 0.0
    reused: bool = False

    def to_dict(self) -> dict[str, Any]:
        return self.__dict__.copy()


@dataclass(frozen=True)
class OKXBronzeResult:
    dataset: str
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
        "open_interest_hist": "open_interest_history",
        "oi_daily": "open_interest_history_daily",
        "open_interest_daily": "open_interest_history_daily",
        "open_interest_history_1d": "open_interest_history_daily",
        "oi_volume": "open_interest_volume",
        "long_short": "long_short_account_ratio",
        "long_short_ratio": "long_short_account_ratio",
        "funding": "funding_rate_history",
        "funding_history": "funding_rate_history",
        "mark": "mark_price_history",
        "index": "index_price_history",
        "taker_volume": "spot_taker_volume",
        "spot_taker": "spot_taker_volume",
    }
    ds = aliases.get(str(dataset).strip(), str(dataset).strip())
    if ds not in OKX_DATASETS:
        raise OKXError(f"Dataset OKX inconnu: {dataset}. Choix: {sorted(OKX_DATASETS)}")
    return ds


def _safe_key(value: str | None) -> str:
    if value is None:
        return "none"
    return str(value).replace("/", "_").replace("\\", "_").replace(":", "-")


def _dataset_key(dataset: str, inst_id: str | None, ccy: str | None, index_inst_id: str | None) -> tuple[str, str]:
    if dataset in {"open_interest_history", "open_interest_history_daily", "funding_rate_history", "mark_price_history"}:
        return "instId", _safe_key(inst_id)
    if dataset in {"open_interest_volume", "long_short_account_ratio", "spot_taker_volume"}:
        return "ccy", _safe_key(ccy)
    if dataset == "index_price_history":
        return "indexInstId", _safe_key(index_inst_id)
    return "key", "unknown"


def _raw_path(raw_root: str | Path, dataset: str, key_type: str, key_value: str, period: str | None, start: str, end: str, mode: str) -> Path:
    period_token = period or "none"
    filename = f"okx_{dataset}_{key_type}_{key_value}_{period_token}_{mode}_{start}_{end}.json"
    return Path(raw_root) / "okx" / dataset / key_type / key_value / period_token / filename


def _bronze_path(bronze_root: str | Path, dataset: str, key_type: str, key_value: str, period: str | None, start: str, end: str, mode: str) -> Path:
    period_token = period or "none"
    filename = f"okx_{dataset}_{key_type}_{key_value}_{period_token}_{mode}_{start}_{end}.parquet"
    return Path(bronze_root) / "okx" / dataset / key_type / key_value / period_token / filename


def _manifest_path(parquet_path: Path) -> Path:
    return parquet_path.with_suffix(".manifest.json")


def _okx_get(endpoint: str, *, params: dict[str, Any], timeout: float = 30.0, session: requests.Session | None = None, allow_business_error: bool = False) -> dict[str, Any]:
    client = session or requests.Session()
    response = client.get(f"{OKX_BASE_URL}{endpoint}", params=params, timeout=timeout, headers={"User-Agent": "meta-data-factory/okx-74b"})
    try:
        payload = response.json()
    except Exception as exc:
        raise OKXError(f"Réponse OKX non JSON endpoint={endpoint} status={response.status_code}") from exc
    if response.status_code != 200:
        raise OKXError(f"Erreur HTTP OKX endpoint={endpoint} status={response.status_code} payload={payload}")
    code = str(payload.get("code", ""))
    if code != "0" and not allow_business_error:
        raise OKXError(f"Erreur API OKX endpoint={endpoint} code={payload.get('code')} msg={payload.get('msg')} payload={payload}")
    return payload


def _row_ts(row: Any, dataset: str) -> int | None:
    try:
        if isinstance(row, dict):
            col = "fundingTime" if dataset == "funding_rate_history" else "ts"
            return int(row.get(col))
        if isinstance(row, list) and row:
            return int(row[0])
    except Exception:
        return None
    return None


def _dedupe_sort_rows(rows: list[Any], dataset: str) -> list[Any]:
    seen: set[int] = set()
    out: list[Any] = []
    for row in rows:
        ts = _row_ts(row, dataset)
        if ts is None:
            out.append(row)
            continue
        if ts in seen:
            continue
        seen.add(ts)
        out.append(row)
    return sorted(out, key=lambda r: (_row_ts(r, dataset) or 0))


def _filter_range(rows: list[Any], dataset: str, start_ms: int | None, end_ms: int | None) -> list[Any]:
    if start_ms is None or end_ms is None:
        return rows
    out = []
    for row in rows:
        ts = _row_ts(row, dataset)
        if ts is None:
            continue
        if int(start_ms) <= ts < int(end_ms):
            out.append(row)
    return out


def _params_for_dataset(dataset: str, *, inst_id: str, ccy: str, index_inst_id: str, period: str | None, limit: int) -> dict[str, Any]:
    if dataset == "open_interest_history":
        return {"instId": inst_id, "period": period or "1H", "limit": int(limit)}
    if dataset == "open_interest_history_daily":
        return {"instId": inst_id, "period": "1D", "limit": int(limit)}
    if dataset == "open_interest_volume":
        return {"ccy": ccy, "period": period or "1H", "limit": int(limit)}
    if dataset == "long_short_account_ratio":
        return {"ccy": ccy, "period": period or "1H", "limit": int(limit)}
    if dataset == "spot_taker_volume":
        return {"ccy": ccy, "period": period or "1H", "instType": "SPOT", "limit": int(limit)}
    if dataset == "funding_rate_history":
        return {"instId": inst_id, "limit": int(limit)}
    if dataset == "mark_price_history":
        return {"instId": inst_id, "bar": period or "1H", "limit": int(limit)}
    if dataset == "index_price_history":
        return {"instId": index_inst_id, "bar": period or "1H", "limit": int(limit)}
    raise OKXError(f"Dataset OKX non supporté: {dataset}")


def _fetch_latest(dataset: str, *, inst_id: str, ccy: str, index_inst_id: str, period: str | None, limit: int, timeout: float, session: requests.Session) -> tuple[list[Any], list[dict[str, Any]]]:
    endpoint = OKX_ENDPOINTS[dataset]
    params = _params_for_dataset(dataset, inst_id=inst_id, ccy=ccy, index_inst_id=index_inst_id, period=period, limit=limit)
    payload = _okx_get(endpoint, params=params, timeout=timeout, session=session)
    rows = payload.get("data", []) or []
    calls = [{"endpoint": endpoint, "params": params, "row_count": len(rows), "okx_code": payload.get("code"), "okx_msg": payload.get("msg", "")}]
    return rows, calls


def _fetch_backwards_with_after(
    dataset: str,
    *,
    inst_id: str,
    ccy: str,
    index_inst_id: str,
    period: str | None,
    start_ms: int,
    end_ms: int,
    limit: int,
    timeout: float,
    sleep_sec: float,
    session: requests.Session,
    max_requests: int,
) -> tuple[list[Any], list[dict[str, Any]]]:
    """OKX historical candle/funding style pagination.

    OKX market history endpoints return reverse chronological rows. In practice,
    `after=<timestamp>` lets us walk backward from the end timestamp. We keep this
    intentionally conservative and filter [start, end) after retrieval.
    """
    endpoint = OKX_ENDPOINTS[dataset]
    rows: list[Any] = []
    calls: list[dict[str, Any]] = []
    cursor_after = int(end_ms)

    for _ in range(int(max_requests)):
        params = _params_for_dataset(dataset, inst_id=inst_id, ccy=ccy, index_inst_id=index_inst_id, period=period, limit=limit)
        params["after"] = str(cursor_after)
        payload = _okx_get(endpoint, params=params, timeout=timeout, session=session, allow_business_error=True)
        batch = payload.get("data", []) or [] if str(payload.get("code")) == "0" else []
        calls.append({"endpoint": endpoint, "params": params, "row_count": len(batch), "okx_code": payload.get("code"), "okx_msg": payload.get("msg", "")})
        if not batch:
            break
        rows.extend(batch)
        ts_values = [t for t in (_row_ts(r, dataset) for r in batch) if t is not None]
        if not ts_values:
            break
        min_ts = min(ts_values)
        if min_ts <= int(start_ms):
            break
        next_after = min_ts - 1
        if next_after >= cursor_after:
            break
        cursor_after = next_after
        if sleep_sec > 0:
            time.sleep(float(sleep_sec))
    rows = _filter_range(_dedupe_sort_rows(rows, dataset), dataset, start_ms, end_ms)
    return rows, calls




def _fetch_funding_history_range(
    *,
    inst_id: str,
    start_ms: int,
    end_ms: int,
    limit: int,
    timeout: float,
    sleep_sec: float,
    session: requests.Session,
    max_requests: int,
) -> tuple[list[Any], list[dict[str, Any]]]:
    """OKX public funding history pagination.

    Funding history uses `before`/`after` cursors rather than begin/end.
    We walk backward from end_ms with before=<oldest fundingTime> and then
    filter [start_ms, end_ms). If OKX returns no historical page, the caller
    will still produce an explicit empty manifest rather than silently mixing
    current data into a historical backfill.
    """
    endpoint = OKX_ENDPOINTS["funding_rate_history"]
    rows: list[Any] = []
    calls: list[dict[str, Any]] = []
    cursor_before = int(end_ms)
    for _ in range(int(max_requests)):
        params = {"instId": inst_id, "limit": int(limit), "before": str(cursor_before)}
        payload = _okx_get(endpoint, params=params, timeout=timeout, session=session, allow_business_error=True)
        batch = payload.get("data", []) or [] if str(payload.get("code")) == "0" else []
        calls.append({"endpoint": endpoint, "params": params, "row_count": len(batch), "okx_code": payload.get("code"), "okx_msg": payload.get("msg", "")})
        if not batch:
            break
        rows.extend(batch)
        ts_values = [t for t in (_row_ts(r, "funding_rate_history") for r in batch) if t is not None]
        if not ts_values:
            break
        min_ts = min(ts_values)
        if min_ts <= int(start_ms):
            break
        next_before = min_ts
        if next_before >= cursor_before:
            break
        cursor_before = next_before
        if sleep_sec > 0:
            time.sleep(float(sleep_sec))
    rows = _filter_range(_dedupe_sort_rows(rows, "funding_rate_history"), "funding_rate_history", start_ms, end_ms)
    return rows, calls

def _fetch_rubik_latest_or_daily_range(
    dataset: str,
    *,
    inst_id: str,
    ccy: str,
    index_inst_id: str,
    period: str | None,
    start_ms: int,
    end_ms: int,
    limit: int,
    timeout: float,
    session: requests.Session,
) -> tuple[list[Any], list[dict[str, Any]], str]:
    """Rubik contract statistics mostly expose rolling windows.

    Sprint74A found that begin/end is unsupported for intraday Rubik series,
    while daily open_interest_history supports range. For Raw/Bronze V1 we
    prefer a transparent latest mode for rolling series and a true range only
    where OKX returns non-empty rows.
    """
    endpoint = OKX_ENDPOINTS[dataset]
    base_params = _params_for_dataset(dataset, inst_id=inst_id, ccy=ccy, index_inst_id=index_inst_id, period=period, limit=limit)
    range_params = {**base_params, "begin": str(start_ms), "end": str(end_ms)}
    calls: list[dict[str, Any]] = []
    payload = _okx_get(endpoint, params=range_params, timeout=timeout, session=session, allow_business_error=True)
    range_rows = payload.get("data", []) or [] if str(payload.get("code")) == "0" else []
    calls.append({"endpoint": endpoint, "params": range_params, "row_count": len(range_rows), "okx_code": payload.get("code"), "okx_msg": payload.get("msg", "")})
    range_rows = _filter_range(_dedupe_sort_rows(range_rows, dataset), dataset, start_ms, end_ms)
    if range_rows:
        return range_rows, calls, "range"

    payload = _okx_get(endpoint, params=base_params, timeout=timeout, session=session, allow_business_error=True)
    latest_rows = payload.get("data", []) or [] if str(payload.get("code")) == "0" else []
    calls.append({"endpoint": endpoint, "params": base_params, "row_count": len(latest_rows), "okx_code": payload.get("code"), "okx_msg": payload.get("msg", "")})
    return _dedupe_sort_rows(latest_rows, dataset), calls, "latest"




def _history_governance(dataset: str, period: str | None, mode: str) -> dict[str, Any]:
    """Dataset-level historical semantics for OKX Sprint 74B.1."""
    if dataset == "open_interest_history_daily":
        return {
            "source_family": "okx_rubik",
            "history_mode": "true_range_daily",
            "retention_semantics": "daily_historical_range",
            "supports_true_range": True,
            "supports_true_pagination": False,
            "supports_incremental_append": True,
            "safe_for_backfill": True,
            "safe_for_live_capture": True,
            "safe_for_silver_historical": True,
            "available_at_policy": "source_timestamp_plus_conservative_daily_publication_lag",
            "revision_risk": "low_to_medium",
            "data_quality_tier": "tier_2_official_statistical_daily",
            "expected_frequency": "1D",
        }
    if dataset == "open_interest_history":
        is_daily = str(period) == "1D" and mode == "range"
        return {
            "source_family": "okx_rubik",
            "history_mode": "true_range_daily" if is_daily else "rolling_window_intraday",
            "retention_semantics": "daily_historical_range" if is_daily else "latest_window_append_required",
            "supports_true_range": bool(is_daily),
            "supports_true_pagination": False,
            "supports_incremental_append": True,
            "safe_for_backfill": bool(is_daily),
            "safe_for_live_capture": True,
            "safe_for_silver_historical": bool(is_daily),
            "available_at_policy": "source_timestamp_plus_conservative_daily_publication_lag" if is_daily else "fetched_at",
            "revision_risk": "low_to_medium" if is_daily else "medium",
            "data_quality_tier": "tier_2_official_statistical_daily" if is_daily else "tier_2_official_statistical_rolling",
            "expected_frequency": str(period) if period else None,
        }
    if dataset in {"open_interest_volume", "long_short_account_ratio", "spot_taker_volume"}:
        return {
            "source_family": "okx_rubik",
            "history_mode": "rolling_window",
            "retention_semantics": "latest_window_append_required",
            "supports_true_range": False,
            "supports_true_pagination": False,
            "supports_incremental_append": True,
            "safe_for_backfill": False,
            "safe_for_live_capture": True,
            "safe_for_silver_historical": False,
            "available_at_policy": "fetched_at",
            "revision_risk": "medium",
            "data_quality_tier": "tier_2_official_statistical_rolling",
            "expected_frequency": str(period) if period else None,
        }
    if dataset in {"mark_price_history", "index_price_history"}:
        return {
            "source_family": "okx_public",
            "history_mode": "true_range_market_history",
            "retention_semantics": "historical_range",
            "supports_true_range": True,
            "supports_true_pagination": True,
            "supports_incremental_append": True,
            "safe_for_backfill": True,
            "safe_for_live_capture": True,
            "safe_for_silver_historical": True,
            "available_at_policy": "source_timestamp_plus_bar_close_lag",
            "revision_risk": "low",
            "data_quality_tier": "tier_1_public_market_history",
            "expected_frequency": str(period) if period else None,
        }
    if dataset == "funding_rate_history":
        return {
            "source_family": "okx_public",
            "history_mode": "cursor_history_before",
            "retention_semantics": "funding_history_cursor",
            "supports_true_range": False,
            "supports_true_pagination": True,
            "supports_incremental_append": True,
            "safe_for_backfill": True,
            "safe_for_live_capture": True,
            "safe_for_silver_historical": True,
            "available_at_policy": "fundingTime_plus_conservative_settlement_lag",
            "revision_risk": "medium",
            "data_quality_tier": "tier_1_public_funding_history",
            "expected_frequency": "8h",
        }
    return {}

def fetch_okx_dataset(
    dataset: str,
    *,
    inst_id: str = "BTC-USDT-SWAP",
    ccy: str = "BTC",
    index_inst_id: str = "BTC-USDT",
    start: str,
    end: str,
    period: str | None = "1H",
    raw_root: str | Path = "data_raw",
    limit: int = 100,
    timeout: float = 30.0,
    overwrite: bool = False,
    sleep_sec: float = 0.2,
    mode: str = "auto",
    max_requests: int = 50,
    session: requests.Session | None = None,
) -> OKXFetchResult:
    started_perf = time.perf_counter()
    ds = _normalize_dataset(dataset)
    if ds == "open_interest_history_daily":
        period = "1D"
        if mode == "auto":
            mode = "range"
    start_ms = _to_ms(start)
    end_ms = _to_ms(end)
    client = session or requests.Session()
    key_type, key_value = _dataset_key(ds, inst_id, ccy, index_inst_id)

    # Initial path uses requested mode; if auto resolves to latest/range, we rewrite path after fetch.
    resolved_mode = mode
    if mode == "auto":
        resolved_mode = "latest" if ds in OKX_RUBIK_LATEST_DATASETS else "range"
    raw_p = _raw_path(raw_root, ds, key_type, key_value, period, start, end, resolved_mode)
    if raw_p.exists() and raw_p.stat().st_size > 0 and not overwrite:
        try:
            payload = json.loads(raw_p.read_text(encoding="utf-8"))
            rows = payload.get("rows", [])
            return OKXFetchResult(ds, inst_id, ccy, index_inst_id, period, resolved_mode, str(raw_p), len(rows), payload.get("fetched_at", _utc_now_iso()), "ok", 0.0, True)
        except Exception:
            pass

    if ds in OKX_RUBIK_LATEST_DATASETS:
        if mode == "range":
            rows, calls, resolved_mode = _fetch_rubik_latest_or_daily_range(ds, inst_id=inst_id, ccy=ccy, index_inst_id=index_inst_id, period=period, start_ms=start_ms, end_ms=end_ms, limit=limit, timeout=timeout, session=client)
        elif mode == "latest":
            rows, calls = _fetch_latest(ds, inst_id=inst_id, ccy=ccy, index_inst_id=index_inst_id, period=period, limit=limit, timeout=timeout, session=client)
            resolved_mode = "latest"
        else:
            rows, calls, resolved_mode = _fetch_rubik_latest_or_daily_range(ds, inst_id=inst_id, ccy=ccy, index_inst_id=index_inst_id, period=period, start_ms=start_ms, end_ms=end_ms, limit=limit, timeout=timeout, session=client)
    else:
        if mode == "latest":
            rows, calls = _fetch_latest(ds, inst_id=inst_id, ccy=ccy, index_inst_id=index_inst_id, period=period, limit=limit, timeout=timeout, session=client)
            resolved_mode = "latest"
        elif ds == "funding_rate_history":
            rows, calls = _fetch_funding_history_range(inst_id=inst_id, start_ms=start_ms, end_ms=end_ms, limit=limit, timeout=timeout, sleep_sec=sleep_sec, session=client, max_requests=max_requests)
            resolved_mode = "range"
        else:
            rows, calls = _fetch_backwards_with_after(ds, inst_id=inst_id, ccy=ccy, index_inst_id=index_inst_id, period=period, start_ms=start_ms, end_ms=end_ms, limit=limit, timeout=timeout, sleep_sec=sleep_sec, session=client, max_requests=max_requests)
            resolved_mode = "range"

    rows = _dedupe_sort_rows(rows, ds)
    raw_p = _raw_path(raw_root, ds, key_type, key_value, period, start, end, resolved_mode)
    fetched_at = _utc_now_iso()
    payload = {
        "source": "okx",
        "dataset": ds,
        "endpoint": OKX_ENDPOINTS[ds],
        "inst_id": inst_id,
        "ccy": ccy,
        "index_inst_id": index_inst_id,
        "key_type": key_type,
        "key_value": key_value,
        "period": period,
        "start": start,
        "end": end,
        "start_ms": start_ms,
        "end_ms": end_ms,
        "mode": resolved_mode,
        "rows": rows,
        "calls": calls,
        "row_count": len(rows),
        "fetched_at": fetched_at,
        "raw_hash": None,
        "sprint": "74B.1_okx_oi_daily_governance_hotfix",
        "history_governance": _history_governance(ds, period, resolved_mode),
        "pit_note": _pit_note(ds),
    }
    payload["raw_hash"] = _json_sha256({k: v for k, v in payload.items() if k != "raw_hash"})
    _atomic_write_json(raw_p, payload)
    return OKXFetchResult(ds, inst_id, ccy, index_inst_id, period, resolved_mode, str(raw_p), len(rows), fetched_at, "ok", time.perf_counter() - started_perf, False)


def _pit_note(dataset: str) -> str:
    notes = {
        "open_interest_history": "Rubik intraday instrument-level OI. Rolling/latest only; not safe for historical backfill. Use available_at=fetched_at if merged. Prefer open_interest_history_daily for official historical OKX OI.",
        "open_interest_history_daily": "Rubik daily instrument-level OI. begin/end range works in audits; safe for daily historical backfill with conservative publication policy.",
        "open_interest_volume": "Rubik ccy-level aggregate OI/volume. Not instrument-level; label clearly before cross-venue comparison.",
        "long_short_account_ratio": "Rubik ccy-level account positioning ratio. Venue-level sentiment, not direct OI.",
        "funding_rate_history": "Funding history; fundingTime is source timestamp.",
        "mark_price_history": "Mark price candles; reference/stress series.",
        "index_price_history": "Index/reference price candles; anchor for premium/basis proxy.",
        "spot_taker_volume": "Rubik SPOT taker volume only; do not label as derivatives taker flow.",
    }
    return notes.get(dataset, "OKX public/Rubik dataset; verify semantics before ML features.")


def fetch_many_okx_datasets(
    datasets: list[str],
    *,
    inst_id: str,
    ccy: str,
    index_inst_id: str,
    start: str,
    end: str,
    period: str | None,
    raw_root: str | Path,
    limit: int = 100,
    timeout: float = 30.0,
    overwrite: bool = False,
    sleep_sec: float = 0.2,
    mode: str = "auto",
    max_requests: int = 50,
) -> list[OKXFetchResult]:
    results = []
    with requests.Session() as session:
        for dataset in datasets:
            result = fetch_okx_dataset(dataset, inst_id=inst_id, ccy=ccy, index_inst_id=index_inst_id, start=start, end=end, period=period, raw_root=raw_root, limit=limit, timeout=timeout, overwrite=overwrite, sleep_sec=sleep_sec, mode=mode, max_requests=max_requests, session=session)
            results.append(result)
            if sleep_sec > 0:
                time.sleep(float(sleep_sec))
    return results


def _rows_to_df(dataset: str, rows: list[Any]) -> pd.DataFrame:
    if not rows:
        cols = OKX_ARRAY_COLUMNS.get(dataset)
        if dataset == "funding_rate_history":
            cols = ["formulaType", "fundingRate", "fundingTime", "instId", "instType", "method", "realizedRate"]
        return pd.DataFrame(columns=cols or [])

    if dataset in OKX_ARRAY_COLUMNS:
        cols = OKX_ARRAY_COLUMNS[dataset]
        norm_rows: list[dict[str, Any]] = []
        for row in rows:
            if isinstance(row, dict):
                norm_rows.append(row)
            elif isinstance(row, list):
                norm_rows.append({col: row[i] if i < len(row) else None for i, col in enumerate(cols)})
            else:
                norm_rows.append({"value": row})
        return pd.DataFrame(norm_rows)

    if dataset == "funding_rate_history":
        return pd.DataFrame(rows)

    return pd.DataFrame(rows)


def _add_time_columns(df: pd.DataFrame, dataset: str, fetched_at: str | None = None, period: str | None = None, mode: str | None = None) -> pd.DataFrame:
    out = df.copy()
    ts_col = "fundingTime" if dataset == "funding_rate_history" else "ts"
    fetched_ts = pd.to_datetime(fetched_at, utc=True, errors="coerce") if fetched_at else pd.Timestamp.now(tz="UTC")
    if ts_col in out.columns:
        out[ts_col] = pd.to_numeric(out[ts_col], errors="coerce").astype("Int64")
        out["okx_source_timestamp"] = pd.to_datetime(out[ts_col], unit="ms", utc=True, errors="coerce")
        gov = _history_governance(dataset, period, mode or "unknown")
        # Rolling Rubik windows are only known to be observable at fetch time.
        # Daily/range market data can later receive a publication lag in Silver.
        if gov.get("available_at_policy") == "fetched_at":
            out["okx_available_at"] = fetched_ts
        else:
            out["okx_available_at"] = out["okx_source_timestamp"]
    else:
        out["okx_source_timestamp"] = pd.NaT
        out["okx_available_at"] = pd.NaT
    out["okx_fetched_at"] = fetched_ts
    out["okx_period"] = period
    return out


def _cast_numeric(df: pd.DataFrame, dataset: str) -> pd.DataFrame:
    out = df.copy()
    for col in OKX_NUMERIC_COLUMNS.get(dataset, []):
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce")
    if dataset == "funding_rate_history":
        for col in ["fundingRate", "realizedRate"]:
            if col in out.columns:
                out[col] = pd.to_numeric(out[col], errors="coerce")
    if "confirm" in out.columns:
        out["confirm"] = pd.to_numeric(out["confirm"], errors="coerce").astype("Int64")
    return out


def _gap_report(df: pd.DataFrame, period: str | None) -> dict[str, Any]:
    if df.empty or "okx_source_timestamp" not in df.columns:
        return {"status": "missing_or_empty", "timestamp_col": "okx_source_timestamp"}
    ts = pd.to_datetime(df["okx_source_timestamp"], utc=True, errors="coerce").dropna().sort_values()
    if ts.empty:
        return {"status": "missing_or_empty", "timestamp_col": "okx_source_timestamp"}
    diffs = ts.diff().dropna()
    expected = PERIOD_TO_FREQ.get(str(period)) if period else None
    report = {
        "timestamp_col": "okx_source_timestamp",
        "rows_with_ts": int(len(ts)),
        "timestamp_min": str(ts.min()),
        "timestamp_max": str(ts.max()),
    }
    if not diffs.empty:
        report["median_step"] = str(diffs.median())
        report["max_step"] = str(diffs.max())
    if expected:
        expected_td = pd.Timedelta(expected)
        gaps = diffs[diffs > expected_td]
        report["expected_freq"] = expected
        report["gap_count"] = int(len(gaps))
        report["status"] = "ok" if len(gaps) == 0 else "gaps_detected"
    else:
        report["status"] = "audited_no_expected_freq"
    return report


def _qa_status(df: pd.DataFrame) -> str:
    if df.empty:
        return "empty"
    if "okx_source_timestamp" not in df.columns:
        return "failed"
    if pd.to_datetime(df["okx_source_timestamp"], utc=True, errors="coerce").isna().all():
        return "failed"
    return "passed"


def write_okx_bronze(raw_paths: list[str | Path], *, bronze_root: str | Path = "data_bronze", overwrite: bool = False, fail_on_qa_error: bool = True) -> list[OKXBronzeResult]:
    results: list[OKXBronzeResult] = []
    for raw_path_value in raw_paths:
        started_perf = time.perf_counter()
        raw_path = Path(raw_path_value)
        payload = json.loads(raw_path.read_text(encoding="utf-8"))
        dataset = _normalize_dataset(payload.get("dataset"))
        key_type = payload.get("key_type") or "key"
        key_value = _safe_key(payload.get("key_value"))
        period = payload.get("period")
        start = payload.get("start", "unknown_start")
        end = payload.get("end", "unknown_end")
        mode = payload.get("mode", "unknown")
        out_path = _bronze_path(bronze_root, dataset, key_type, key_value, period, start, end, mode)
        manifest_path = _manifest_path(out_path)
        if out_path.exists() and out_path.stat().st_size > 0 and not overwrite:
            try:
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                results.append(OKXBronzeResult(dataset, str(out_path), str(manifest_path), int(manifest.get("row_count", 0)), int(manifest.get("column_count", 0)), manifest.get("timestamp_min"), manifest.get("timestamp_max"), manifest.get("qa_status", "unknown"), 0.0, True))
                continue
            except Exception:
                pass
        rows = payload.get("rows", []) or []
        df = _rows_to_df(dataset, rows)
        df = _cast_numeric(df, dataset)
        df = _add_time_columns(df, dataset, fetched_at=payload.get("fetched_at"), period=period, mode=mode)
        df["okx_dataset"] = dataset
        df["okx_key_type"] = key_type
        df["okx_key_value"] = key_value
        df["okx_mode"] = mode
        df["okx_source"] = "okx"
        if "okx_source_timestamp" in df.columns:
            df = df.dropna(subset=["okx_source_timestamp"]).sort_values("okx_source_timestamp").drop_duplicates(subset=["okx_source_timestamp"], keep="last")
        qa = _qa_status(df)
        if qa == "failed" and fail_on_qa_error:
            raise OKXError(f"QA Bronze OKX failed dataset={dataset} raw_path={raw_path}")
        _atomic_write_parquet(df, out_path)
        ts_min = str(pd.to_datetime(df["okx_source_timestamp"], utc=True, errors="coerce").min()) if not df.empty else None
        ts_max = str(pd.to_datetime(df["okx_source_timestamp"], utc=True, errors="coerce").max()) if not df.empty else None
        manifest = {
            "source": "okx",
            "dataset": dataset,
            "endpoint": payload.get("endpoint"),
            "key_type": key_type,
            "key_value": key_value,
            "period": period,
            "mode": mode,
            "raw_path": str(raw_path),
            "output_path": str(out_path),
            "row_count": int(len(df)),
            "column_count": int(len(df.columns)),
            "columns": list(df.columns),
            "dtypes": {c: str(t) for c, t in df.dtypes.items()},
            "timestamp_min": ts_min,
            "timestamp_max": ts_max,
            "qa_status": qa,
            "gap_report": _gap_report(df, period),
            "request_calls": payload.get("calls", []),
            "pit_note": payload.get("pit_note") or _pit_note(dataset),
            "history_governance": payload.get("history_governance") or _history_governance(dataset, period, mode),
            "range_requested": {"start": payload.get("start"), "end": payload.get("end"), "start_ms": payload.get("start_ms"), "end_ms": payload.get("end_ms")},
            "write_state": "complete",
            "sprint": "74B.1_okx_oi_daily_governance_hotfix",
        }
        _atomic_write_json(manifest_path, manifest)
        results.append(OKXBronzeResult(dataset, str(out_path), str(manifest_path), int(len(df)), int(len(df.columns)), ts_min, ts_max, qa, time.perf_counter() - started_perf, False))
    return results


def run_okx_e2e(
    *,
    datasets: list[str],
    inst_id: str,
    ccy: str,
    index_inst_id: str,
    start: str,
    end: str,
    period: str | None,
    raw_root: str | Path,
    bronze_root: str | Path,
    limit: int = 100,
    timeout: float = 30.0,
    overwrite: bool = False,
    sleep_sec: float = 0.2,
    mode: str = "auto",
    max_requests: int = 50,
    fail_on_qa_error: bool = True,
) -> dict[str, Any]:
    fetch_results = fetch_many_okx_datasets(datasets, inst_id=inst_id, ccy=ccy, index_inst_id=index_inst_id, start=start, end=end, period=period, raw_root=raw_root, limit=limit, timeout=timeout, overwrite=overwrite, sleep_sec=sleep_sec, mode=mode, max_requests=max_requests)
    bronze_results = write_okx_bronze([r.raw_path for r in fetch_results], bronze_root=bronze_root, overwrite=overwrite, fail_on_qa_error=fail_on_qa_error)
    return {
        "status": "ok",
        "source": "okx",
        "datasets": [_normalize_dataset(d) for d in datasets],
        "inst_id": inst_id,
        "ccy": ccy,
        "index_inst_id": index_inst_id,
        "period": period,
        "start": start,
        "end": end,
        "fetch": [r.to_dict() for r in fetch_results],
        "bronze": [r.to_dict() for r in bronze_results],
    }
