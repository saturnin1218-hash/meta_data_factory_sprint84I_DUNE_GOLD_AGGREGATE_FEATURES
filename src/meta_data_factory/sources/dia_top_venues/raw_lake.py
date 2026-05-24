from __future__ import annotations

import hashlib
import json
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import quote

import pandas as pd

DIA_API_BASE = "https://api.diadata.org/v1"
TOP_VENUES = ("binance", "bybit", "okx", "coinbase")

# Conservative defaults: stablecoins only. DIA assetQuotation uses blockchain/address.
STABLECOIN_ASSETS: dict[str, str] = {
    "USDT_ETH": "ethereum:0xdAC17F958D2ee523a2206206994597C13D831ec7",
    "USDC_ETH": "ethereum:0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48",
    "DAI_ETH": "ethereum:0x6B175474E89094C44Da98b954EedeAC495271d0F",
}


@dataclass(frozen=True)
class TopVenueRawResult:
    raw_root: str
    manifest_path: str
    file_count: int
    status: str


def utc_now() -> pd.Timestamp:
    return pd.Timestamp(datetime.now(timezone.utc))


def _json_dumps(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


def payload_hash(payload: Any) -> str:
    return hashlib.sha256(_json_dumps(payload).encode("utf-8")).hexdigest()


def _symbol_to_okx_inst(symbol: str) -> str:
    s = symbol.upper().replace("/", "").replace("-", "")
    # Keep this small and deterministic for USDT pairs.
    if s.endswith("USDT"):
        return f"{s[:-4]}-USDT"
    if s.endswith("USD"):
        return f"{s[:-3]}-USD"
    return symbol.upper().replace("/", "-")


def _symbol_to_coinbase_product(symbol: str) -> str:
    s = symbol.upper().replace("/", "").replace("-", "")
    if s.endswith("USDT"):
        return f"{s[:-4]}-USDT"
    if s.endswith("USD"):
        return f"{s[:-3]}-USD"
    return symbol.upper().replace("/", "-")


def build_top_venue_url(venue: str, symbol: str, *, kind: str = "ticker") -> str:
    """Build official public REST URLs for the limited top-venues raw layer.

    The layer deliberately fetches raw snapshots only. Feature engineering is
    deferred to later sprints.
    """
    v = venue.lower().strip()
    sym = symbol.upper().replace("/", "").replace("-", "")
    if v == "binance":
        if kind == "bookTicker":
            return f"https://api.binance.com/api/v3/ticker/bookTicker?symbol={quote(sym, safe='')}"
        return f"https://api.binance.com/api/v3/ticker/24hr?symbol={quote(sym, safe='')}"
    if v == "bybit":
        return f"https://api.bybit.com/v5/market/tickers?category=spot&symbol={quote(sym, safe='')}"
    if v == "okx":
        return f"https://www.okx.com/api/v5/market/ticker?instId={quote(_symbol_to_okx_inst(sym), safe='')}"
    if v == "coinbase":
        return f"https://api.exchange.coinbase.com/products/{quote(_symbol_to_coinbase_product(sym), safe='')}/ticker"
    raise ValueError(f"Unsupported venue: {venue!r}. Supported: {', '.join(TOP_VENUES)}")


def build_dia_asset_quotation_url(asset_spec: str, *, base_url: str = DIA_API_BASE) -> str:
    """Build DIA assetQuotation URL from 'blockchain:asset_address'."""
    if ":" not in asset_spec:
        raise ValueError("DIA asset spec must be 'blockchain:asset_address'")
    blockchain, asset = asset_spec.split(":", 1)
    return f"{base_url.rstrip('/')}/assetQuotation/{quote(blockchain, safe='')}/{quote(asset, safe='')}"


def build_dia_chartpoints_url(
    *,
    filter_name: str,
    exchange: str,
    symbol: str,
    base_url: str = DIA_API_BASE,
) -> str:
    """Build DIA historical chartPoints URL.

    DIA exposes historical chart series via paths such as
    /v1/chartPoints/{filter}/{exchange}/{symbol}. The symbol is the base asset
    used by DIA (BTC, ETH, ...), while the venue/exchange names are normalised
    to DIA-style casing by the caller.
    """
    return (
        f"{base_url.rstrip('/')}/chartPoints/"
        f"{quote(filter_name, safe='')}/"
        f"{quote(exchange, safe='')}/"
        f"{quote(symbol, safe='')}"
    )


def _base_asset_from_symbol(symbol: str) -> str:
    s = symbol.upper().replace("/", "").replace("-", "")
    for suffix in ("USDT", "USDC", "USD", "EUR"):
        if s.endswith(suffix):
            return s[: -len(suffix)]
    return s


def _dia_exchange_name(venue: str) -> str:
    mapping = {
        "binance": "Binance",
        "bybit": "ByBit",
        "okx": "OKX",
        "coinbase": "CoinBase",
    }
    return mapping.get(venue.lower().strip(), venue)


def http_get_json(url: str, *, timeout: float = 20.0) -> tuple[dict[str, Any] | list[Any] | None, int | None, str | None]:
    req = urllib.request.Request(url, headers={"User-Agent": "meta-data-factory/72D"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status = int(getattr(resp, "status", 200))
            body = resp.read().decode("utf-8")
            return json.loads(body), status, None
    except urllib.error.HTTPError as exc:
        body = None
        try:
            body = exc.read().decode("utf-8")[:500]
        except Exception:
            body = str(exc)
        return None, int(exc.code), body
    except Exception as exc:
        return None, None, str(exc)


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str), encoding="utf-8")


def _date_token(ts: pd.Timestamp | None = None) -> str:
    t = ts or utc_now()
    return t.strftime("%Y-%m-%d")


def fetch_dia_and_top_venues_raw(
    *,
    symbol: str,
    raw_root: str | Path = "data_raw",
    venues: Iterable[str] = TOP_VENUES,
    dia_assets: Iterable[str] | None = None,
    include_venue_kinds: Iterable[str] = ("ticker", "bookTicker"),
    timeout: float = 20.0,
    overwrite: bool = False,
    start: str | None = None,
    end: str | None = None,
    dia_historical_filters: Iterable[str] = ("MEDIR120",),
) -> TopVenueRawResult:
    """Fetch raw DIA/top-venue data.

    Without start/end, this collector stores current snapshots. With start/end,
    it additionally queries DIA historical chartPoints for the requested symbol
    and top venues. Raw payloads are preserved; feature engineering is deferred
    to the Bronze/Gold layers.
    """
    start_ts = pd.to_datetime(start, utc=True, errors="coerce") if start else None
    end_ts = pd.to_datetime(end, utc=True, errors="coerce") if end else None
    historical_mode = start_ts is not None and end_ts is not None
    if historical_mode and (pd.isna(start_ts) or pd.isna(end_ts) or start_ts >= end_ts):
        raise ValueError(f"Période DIA historique invalide: start={start} end={end}")
    root_date = f"{start_ts.strftime('%Y-%m-%d')}_{end_ts.strftime('%Y-%m-%d')}" if historical_mode else _date_token()
    root = Path(raw_root) / "dia_top_venues" / symbol.upper() / root_date
    fetched_at = utc_now()
    files: list[str] = []
    errors: list[dict[str, Any]] = []

    for venue in venues:
        venue_l = venue.lower().strip()
        if venue_l not in TOP_VENUES:
            raise ValueError(f"Unsupported venue: {venue}")
        for kind in include_venue_kinds:
            if venue_l != "binance" and kind == "bookTicker":
                # Bybit/OKX/Coinbase ticker payloads already contain bid/ask when available.
                continue
            url = build_top_venue_url(venue_l, symbol, kind=kind)
            payload, status, err = http_get_json(url, timeout=timeout)
            envelope = {
                "source": "top_venue",
                "venue": venue_l,
                "kind": kind,
                "symbol": symbol.upper(),
                "url": url,
                "http_status": status,
                "fetch_timestamp": fetched_at.isoformat(),
                "available_at": utc_now().isoformat(),
                "error": err,
                "payload": payload,
                "payload_hash": payload_hash(payload) if payload is not None else None,
            }
            out = root / "venues" / venue_l / f"{kind}_{int(time.time_ns())}.json"
            if out.exists() and not overwrite:
                continue
            _write_json(out, envelope)
            files.append(str(out))
            if err:
                errors.append({"venue": venue_l, "kind": kind, "error": err, "status": status})

    if historical_mode:
        dia_symbol = _base_asset_from_symbol(symbol)
        for venue in venues:
            venue_l = venue.lower().strip()
            if venue_l not in TOP_VENUES:
                raise ValueError(f"Unsupported venue: {venue}")
            dia_exchange = _dia_exchange_name(venue_l)
            for filter_name in dia_historical_filters:
                url = build_dia_chartpoints_url(filter_name=str(filter_name), exchange=dia_exchange, symbol=dia_symbol)
                payload, status, err = http_get_json(url, timeout=timeout)
                envelope = {
                    "source": "DIA",
                    "endpoint": "chartPoints",
                    "source_group_hint": "top_venue",
                    "venue": venue_l,
                    "dia_exchange": dia_exchange,
                    "filter": str(filter_name),
                    "symbol": symbol.upper(),
                    "dia_symbol": dia_symbol,
                    "start": start_ts.isoformat() if start_ts is not None else None,
                    "end": end_ts.isoformat() if end_ts is not None else None,
                    "url": url,
                    "http_status": status,
                    "fetch_timestamp": fetched_at.isoformat(),
                    "available_at": fetched_at.isoformat(),
                    "error": err,
                    "payload": payload,
                    "payload_hash": payload_hash(payload) if payload is not None else None,
                }
                out = root / "dia_chartpoints" / venue_l / f"{filter_name}_{int(time.time_ns())}.json"
                _write_json(out, envelope)
                files.append(str(out))
                if err:
                    errors.append({"source": "DIA", "endpoint": "chartPoints", "venue": venue_l, "filter": str(filter_name), "error": err, "status": status})

    for asset_spec in (dia_assets or []):
        url = build_dia_asset_quotation_url(asset_spec)
        payload, status, err = http_get_json(url, timeout=timeout)
        blockchain, asset = asset_spec.split(":", 1)
        envelope = {
            "source": "DIA",
            "endpoint": "assetQuotation",
            "asset_spec": asset_spec,
            "blockchain": blockchain,
            "asset": asset,
            "quote": "USD",
            "url": url,
            "http_status": status,
            "fetch_timestamp": fetched_at.isoformat(),
            "available_at": utc_now().isoformat(),
            "error": err,
            "payload": payload,
            "payload_hash": payload_hash(payload) if payload is not None else None,
        }
        out = root / "dia" / blockchain / f"assetQuotation_{asset[:12]}_{int(time.time_ns())}.json"
        _write_json(out, envelope)
        files.append(str(out))
        if err:
            errors.append({"source": "DIA", "asset_spec": asset_spec, "error": err, "status": status})

    manifest = {
        "schema_version": "dia_top_venues_raw_v72e3",
        "symbol": symbol.upper(),
        "raw_root": str(root),
        "file_count": len(files),
        "files": files,
        "errors": errors,
        "status": "passed" if not errors else "partial",
        "fetched_at": fetched_at.isoformat(),
        "policy": {
            "feature_engineering_allowed": False,
            "top_venues": list(TOP_VENUES),
            "purpose": "raw_data_lake_only",
            "historical_mode": historical_mode,
            "historical_start": start_ts.isoformat() if start_ts is not None else None,
            "historical_end": end_ts.isoformat() if end_ts is not None else None,
            "dia_historical_filters": list(dia_historical_filters),
        },
    }
    manifest_path = root / "dia_top_venues_raw.manifest.json"
    _write_json(manifest_path, manifest)
    return TopVenueRawResult(str(root), str(manifest_path), len(files), manifest["status"])


def _to_num(value: Any) -> float | None:
    v = pd.to_numeric(value, errors="coerce")
    if pd.isna(v):
        return None
    return float(v)


def _first(payload: dict[str, Any], keys: Iterable[str]) -> Any:
    for k in keys:
        if k in payload:
            return payload[k]
    return None


def _normalize_binance(payload: dict[str, Any], envelope: dict[str, Any]) -> dict[str, Any]:
    kind = envelope.get("kind")
    if kind == "bookTicker":
        bid = _to_num(payload.get("bidPrice"))
        ask = _to_num(payload.get("askPrice"))
        mid = (bid + ask) / 2 if bid is not None and ask is not None else None
        return {"price": mid, "bid": bid, "ask": ask, "bid_qty": _to_num(payload.get("bidQty")), "ask_qty": _to_num(payload.get("askQty")), "volume": None}
    return {"price": _to_num(payload.get("lastPrice")), "bid": _to_num(payload.get("bidPrice")), "ask": _to_num(payload.get("askPrice")), "volume": _to_num(payload.get("volume")), "quote_volume": _to_num(payload.get("quoteVolume"))}


def _normalize_bybit(payload: dict[str, Any]) -> dict[str, Any]:
    item = ((payload.get("result") or {}).get("list") or [{}])[0]
    bid = _to_num(item.get("bid1Price"))
    ask = _to_num(item.get("ask1Price"))
    return {"price": _to_num(item.get("lastPrice")), "bid": bid, "ask": ask, "bid_qty": _to_num(item.get("bid1Size")), "ask_qty": _to_num(item.get("ask1Size")), "volume": _to_num(item.get("volume24h")), "quote_volume": _to_num(item.get("turnover24h"))}


def _normalize_okx(payload: dict[str, Any]) -> dict[str, Any]:
    item = (payload.get("data") or [{}])[0]
    return {"price": _to_num(item.get("last")), "bid": _to_num(item.get("bidPx")), "ask": _to_num(item.get("askPx")), "bid_qty": _to_num(item.get("bidSz")), "ask_qty": _to_num(item.get("askSz")), "volume": _to_num(item.get("vol24h")), "quote_volume": _to_num(item.get("volCcy24h"))}


def _normalize_coinbase(payload: dict[str, Any]) -> dict[str, Any]:
    return {"price": _to_num(payload.get("price")), "bid": _to_num(payload.get("bid")), "ask": _to_num(payload.get("ask")), "volume": _to_num(payload.get("volume")), "quote_volume": None}


def _normalize_dia(payload: dict[str, Any]) -> dict[str, Any]:
    price = _first(payload, ("Price", "price", "Value", "value"))
    volume = _first(payload, ("Volume", "volume", "VolumeUSD", "volume_usd"))
    vwap = _first(payload, ("VWAP", "vwap", "VolumeWeightedAveragePrice"))
    twap = _first(payload, ("TWAP", "twap", "TimeWeightedAveragePrice"))
    source_ts = _first(payload, ("Time", "time", "Timestamp", "timestamp", "updated_at"))
    return {"price": _to_num(price), "volume": _to_num(volume), "vwap": _to_num(vwap), "twap": _to_num(twap), "source_timestamp": source_ts}


def _iter_chartpoint_items(payload: Any) -> list[dict[str, Any]]:
    """Return normalized DIA chart point rows from all known response shapes.

    DIA's chartPoints endpoint currently documents a nested shape like::

        {"DataPoints": [{"Series": [{
          "columns": ["time", "exchange", "filter", "symbol", "value"],
          "values": [["2020-05-19T08:02:09Z", "GateIO", "MEDIR120", "EOS", 2.62]]
        }]}]}

    Older/sample payloads may also be a list of dictionaries, a dictionary with
    Points/Data/Values, or a list of positional arrays.  The Bronze layer must
    keep the historical points rather than silently falling back to snapshot-only
    rows, so this parser is intentionally permissive and converts positional
    rows into dictionaries.
    """
    def _rows_from_columns_values(columns: Any, values: Any) -> list[dict[str, Any]]:
        if not isinstance(columns, list) or not isinstance(values, list):
            return []
        out: list[dict[str, Any]] = []
        cols = [str(c) for c in columns]
        for row in values:
            if isinstance(row, dict):
                out.append(row)
            elif isinstance(row, (list, tuple)):
                out.append({cols[i]: row[i] for i in range(min(len(cols), len(row)))})
        return out

    def _walk(obj: Any) -> list[dict[str, Any]]:
        if isinstance(obj, list):
            out: list[dict[str, Any]] = []
            for x in obj:
                if isinstance(x, dict):
                    # A direct point dictionary.
                    if any(k in x for k in ("time", "Time", "timestamp", "Timestamp", "date", "Date")) and any(k in x for k in ("value", "Value", "price", "Price", "close", "Close")):
                        out.append(x)
                    else:
                        out.extend(_walk(x))
                elif isinstance(x, (list, tuple)) and len(x) >= 2:
                    # Common positional fallback: [time, value] or
                    # [time, exchange, filter, symbol, value].
                    if len(x) >= 5:
                        out.append({"time": x[0], "exchange": x[1], "filter": x[2], "symbol": x[3], "value": x[4]})
                    else:
                        out.append({"time": x[0], "value": x[1]})
            return out
        if isinstance(obj, dict):
            rows = _rows_from_columns_values(obj.get("columns") or obj.get("Columns"), obj.get("values") or obj.get("Values"))
            if rows:
                return rows
            out: list[dict[str, Any]] = []
            # First inspect documented / common containers.
            for key in ("DataPoints", "datapoints", "dataPoints", "Series", "series", "Points", "points", "Data", "data", "Values", "values"):
                val = obj.get(key)
                if val is not None:
                    out.extend(_walk(val))
            if out:
                return out
            if any(k in obj for k in ("time", "Time", "timestamp", "Timestamp", "date", "Date")) and any(k in obj for k in ("value", "Value", "price", "Price", "close", "Close")):
                return [obj]
        return []

    return _walk(payload)


def _parse_chartpoint_item(item: dict[str, Any]) -> tuple[pd.Timestamp | pd.NaT, float | None]:
    ts_raw = _first(item, ("time", "Time", "timestamp", "Timestamp", "date", "Date"))
    val_raw = _first(item, ("value", "Value", "price", "Price", "close", "Close"))
    ts = pd.to_datetime(ts_raw, utc=True, errors="coerce")
    # Some DIA chart payloads use Unix seconds/ms. pd.to_datetime integers default
    # to ns, so rescue plausible numeric epochs explicitly.
    if pd.isna(ts) and ts_raw is not None:
        n = pd.to_numeric(ts_raw, errors="coerce")
        if not pd.isna(n):
            unit = "ms" if float(n) > 10_000_000_000 else "s"
            ts = pd.to_datetime(float(n), unit=unit, utc=True, errors="coerce")
    return ts, _to_num(val_raw)


def normalize_raw_snapshots(path: str | Path) -> list[dict[str, Any]]:
    envelope = json.loads(Path(path).read_text(encoding="utf-8"))
    payload = envelope.get("payload")
    if payload is None or envelope.get("error"):
        return []
    if str(envelope.get("endpoint", "")).lower() == "chartpoints":
        requested_start_ts = pd.to_datetime(envelope.get("start"), utc=True, errors="coerce")
        requested_end_ts = pd.to_datetime(envelope.get("end"), utc=True, errors="coerce")
        rows: list[dict[str, Any]] = []
        for item in _iter_chartpoint_items(payload):
            source_ts, value = _parse_chartpoint_item(item)
            if pd.isna(source_ts) or value is None:
                continue
            # DIA chartPoints returns the available historical chart series for
            # the requested filter/exchange/symbol. The REST path does not take
            # start/end parameters, so Bronze must NOT silently drop points when
            # the API returns a wider history than requested. Keep the requested
            # window as lineage and expose a boolean for downstream filtering.
            in_requested_window = True
            if not pd.isna(requested_start_ts) and source_ts < requested_start_ts:
                in_requested_window = False
            if not pd.isna(requested_end_ts) and source_ts >= requested_end_ts:
                in_requested_window = False
            point_filter = _first(item, ("filter", "Filter")) or envelope.get("filter")
            point_symbol = _first(item, ("symbol", "Symbol")) or envelope.get("dia_symbol")
            point_exchange = _first(item, ("exchange", "Exchange")) or envelope.get("dia_exchange")
            # Historical chart points are available after their observation. DIA
            # gives chart aggregates, so we use source_ts as the PIT merge clock
            # and keep fetch_timestamp separately for lineage/reproducibility.
            rows.append({
                "source_group": "top_venue",
                "source": "DIA",
                "venue": envelope.get("venue"),
                "endpoint": "chartPoints",
                "asset": envelope.get("symbol"),
                "quote": "USD",
                "chain": None,
                "price": value,
                "value": value,
                "bid": None,
                "ask": None,
                "mid": value,
                "spread": None,
                "bid_qty": None,
                "ask_qty": None,
                "volume": value if str(point_filter).upper().startswith("VOL") else None,
                "quote_volume": None,
                "vwap": None,
                "twap": None,
                "source_timestamp": source_ts,
                "available_at": source_ts,
                "fetch_timestamp": pd.to_datetime(envelope.get("fetch_timestamp"), utc=True, errors="coerce"),
                "payload_hash": envelope.get("payload_hash"),
                "raw_path": str(path),
                "filter": point_filter,
                "dia_filter": point_filter,
                "dia_symbol": point_symbol,
                "dia_exchange": point_exchange,
                "requested_start": requested_start_ts,
                "requested_end": requested_end_ts,
                "in_requested_window": bool(in_requested_window),
            })
        return rows
    row = normalize_raw_snapshot(path)
    return [row] if row is not None else []


def normalize_raw_snapshot(path: str | Path) -> dict[str, Any] | None:
    envelope = json.loads(Path(path).read_text(encoding="utf-8"))
    payload = envelope.get("payload")
    if payload is None or envelope.get("error"):
        return None
    source = str(envelope.get("source", "")).lower()
    venue = envelope.get("venue")
    if source == "dia":
        values = _normalize_dia(payload if isinstance(payload, dict) else {})
        group = "dia"
        asset = envelope.get("asset_spec")
        quote_ccy = envelope.get("quote", "USD")
    else:
        p = payload if isinstance(payload, dict) else {}
        venue_l = str(venue).lower()
        if venue_l == "binance":
            values = _normalize_binance(p, envelope)
        elif venue_l == "bybit":
            values = _normalize_bybit(p)
        elif venue_l == "okx":
            values = _normalize_okx(p)
        elif venue_l == "coinbase":
            values = _normalize_coinbase(p)
        else:
            return None
        group = "top_venue"
        asset = envelope.get("symbol")
        quote_ccy = "USDT" if str(asset).upper().endswith("USDT") else "USD"
    fetch_ts = pd.to_datetime(envelope.get("fetch_timestamp"), utc=True, errors="coerce")
    available_at = pd.to_datetime(envelope.get("available_at"), utc=True, errors="coerce")
    source_ts = pd.to_datetime(values.pop("source_timestamp", None), utc=True, errors="coerce")
    if pd.isna(source_ts):
        source_ts = available_at
    price = values.get("price")
    bid = values.get("bid")
    ask = values.get("ask")
    spread = (ask - bid) if bid is not None and ask is not None else None
    mid = ((ask + bid) / 2) if bid is not None and ask is not None else price
    return {
        "source_group": group,
        "source": envelope.get("source"),
        "venue": venue,
        "endpoint": envelope.get("endpoint") or envelope.get("kind"),
        "asset": asset,
        "quote": quote_ccy,
        "chain": envelope.get("blockchain"),
        "price": price,
        "bid": bid,
        "ask": ask,
        "mid": mid,
        "spread": spread,
        "bid_qty": values.get("bid_qty"),
        "ask_qty": values.get("ask_qty"),
        "volume": values.get("volume"),
        "quote_volume": values.get("quote_volume"),
        "vwap": values.get("vwap"),
        "twap": values.get("twap"),
        "source_timestamp": source_ts,
        "available_at": available_at,
        "fetch_timestamp": fetch_ts,
        "payload_hash": envelope.get("payload_hash"),
        "raw_path": str(path),
    }


def _write_dataframe(df: pd.DataFrame, path_no_suffix: Path) -> str:
    path_no_suffix.parent.mkdir(parents=True, exist_ok=True)
    parquet_path = path_no_suffix.with_suffix(".parquet")
    try:
        df.to_parquet(parquet_path, index=False)
        return str(parquet_path)
    except Exception:
        csv_path = path_no_suffix.with_suffix(".csv")
        df.to_csv(csv_path, index=False)
        return str(csv_path)


def write_top_venues_bronze(
    *,
    raw_root: str | Path = "data_raw",
    bronze_root: str | Path = "data_bronze",
    symbol: str | None = None,
    overwrite: bool = False,
) -> dict[str, Any]:
    raw_base = Path(raw_root) / "dia_top_venues"
    if symbol:
        search_root = raw_base / symbol.upper()
    else:
        search_root = raw_base
    files = sorted(search_root.rglob("*.json"))
    rows: list[dict[str, Any]] = []
    for f in files:
        if f.name.endswith(".manifest.json"):
            continue
        rows.extend(normalize_raw_snapshots(f))
    df = pd.DataFrame(rows)
    for col in ("source_timestamp", "available_at", "fetch_timestamp"):
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], utc=True, errors="coerce")
    if not df.empty:
        # Keep a stable schema even when a run contains only live venue snapshots
        # or only DIA chartPoints.  This also prevents chartPoints from being
        # collapsed across filters when MA120/VOL120/MEDIR120 share timestamps.
        for optional_col in (
            "filter", "value", "dia_filter", "dia_symbol", "dia_exchange",
            "requested_start", "requested_end", "in_requested_window",
        ):
            if optional_col not in df.columns:
                df[optional_col] = pd.NA
        df = df.drop_duplicates(subset=["source_group", "venue", "endpoint", "asset", "available_at", "filter", "payload_hash"], keep="last")
        df = df.sort_values(["available_at", "source_group", "venue", "filter"], na_position="last")
    sym_token = symbol.upper() if symbol else "ALL"
    out_base = Path(bronze_root) / "dia_top_venues" / sym_token / "bronze_dia_top_venues"
    out_path = _write_dataframe(df, out_base)
    manifest = {
        "schema_version": "dia_top_venues_bronze_v72e3",
        "symbol": sym_token,
        "raw_root": str(search_root),
        "output_path": out_path,
        "row_count": int(len(df)),
        "column_count": int(len(df.columns)),
        "sources": sorted([str(x) for x in df.get("source_group", pd.Series(dtype=str)).dropna().unique()]) if not df.empty else [],
        "venues": sorted([str(x) for x in df.get("venue", pd.Series(dtype=str)).dropna().unique()]) if not df.empty else [],
        "qa": {
            "duplicate_count": int(df.duplicated().sum()) if not df.empty else 0,
            "naive_datetime_columns": [],
            "non_utc_datetime_columns": [],
            "feature_engineering_allowed": False,
        },
        "status": "passed",
    }
    manifest_path = Path(out_path).with_suffix(".manifest.json")
    _write_json(manifest_path, manifest)
    return manifest
