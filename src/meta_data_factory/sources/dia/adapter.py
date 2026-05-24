from __future__ import annotations

from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

import pandas as pd

DIA_API_BASE = "https://api.diadata.org/v1"


@dataclass(frozen=True)
class DIAPriceRecord:
    symbol: str
    quote: str
    timestamp: pd.Timestamp
    dia_price: float | None
    dia_vwap: float | None = None
    dia_twap: float | None = None
    dia_volume: float | None = None
    dia_source: str = "DIA"


def build_token_price_url(symbol: str, quote: str = "USD", *, base_url: str = DIA_API_BASE) -> str:
    """Build a deterministic DIA token-price URL.

    The exact endpoint may vary by DIA product/asset notation; keeping this in a
    small adapter isolates that external contract from the rest of the pipeline.
    Network I/O is intentionally not performed here so tests stay deterministic.
    """
    sym = quote_token(symbol.upper())
    q = quote_token(quote.upper())
    return f"{base_url.rstrip('/')}/assetQuotation/{sym}/{q}"


def quote_token(value: str) -> str:
    return quote(str(value), safe="")


def _first_present(payload: dict[str, Any], keys: tuple[str, ...]) -> Any:
    for key in keys:
        if key in payload:
            return payload[key]
    return None


def normalize_dia_price_payload(payload: dict[str, Any], *, symbol: str, quote: str = "USD") -> pd.DataFrame:
    """Normalize one DIA price payload into a PIT-ready one-row DataFrame.

    Supported field aliases are deliberately permissive because DIA endpoints can
    expose slightly different JSON shapes depending on the token-price product.
    The output schema is stable for the governed cross-exchange context layer.
    """
    if not isinstance(payload, dict):
        raise TypeError("payload must be a dict")
    ts_raw = _first_present(payload, ("Time", "time", "timestamp", "Timestamp", "updated_at"))
    if ts_raw is None:
        ts = pd.Timestamp.utcnow().tz_convert("UTC")
    else:
        ts = pd.to_datetime(ts_raw, utc=True, errors="coerce")
        if pd.isna(ts):
            ts = pd.Timestamp.utcnow().tz_convert("UTC")
    price = _first_present(payload, ("Price", "price", "Value", "value"))
    vwap = _first_present(payload, ("VWAP", "vwap", "VolumeWeightedAveragePrice"))
    twap = _first_present(payload, ("TWAP", "twap", "TimeWeightedAveragePrice"))
    volume = _first_present(payload, ("Volume", "volume", "VolumeUSD", "volume_usd"))
    df = pd.DataFrame({
        "symbol": [symbol.upper()],
        "dia_quote": [quote.upper()],
        "dia_observation_timestamp": [ts],
        "dia_effective_available_at": [ts],
        "dia_price": [pd.to_numeric(price, errors="coerce")],
        "dia_vwap": [pd.to_numeric(vwap, errors="coerce")],
        "dia_twap": [pd.to_numeric(twap, errors="coerce")],
        "dia_volume": [pd.to_numeric(volume, errors="coerce")],
        "dia_source": ["DIA"],
    })
    for c in ("dia_observation_timestamp", "dia_effective_available_at"):
        df[c] = pd.to_datetime(df[c], utc=True, errors="coerce")
    return df
