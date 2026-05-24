from __future__ import annotations

from dataclasses import dataclass, asdict
from zoneinfo import ZoneInfo
from typing import Any

import pandas as pd


@dataclass(frozen=True)
class MarketCalendarProfile:
    calendar: str
    timezone: str
    typical_close_local: str | None
    availability_policy: str
    market_closed_nan_reason: str
    delay: str = "15m"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


US_TICKERS = {"^GSPC", "^IXIC", "^VIX", "DX-Y.NYB", "TLT"}
EU_TICKERS = {"^FCHI", "^GDAXI"}
JP_TICKERS = {"^N225"}
CME_TICKERS = {"GC=F", "CL=F"}


def yfinance_calendar_profile(ticker: str, *, policy: str = "market_close_plus_delay", delay: str = "15m") -> MarketCalendarProfile:
    """Return the causal daily-bar availability profile used for yfinance joins.

    Sprint 76C replaces the older `timestamp_plus_1D_conservative` default with
    a market-close based estimate for daily market bars. This is still PIT-safe:
    an observation can only be joined after the local exchange close plus a
    configurable delay. The previous conservative policy remains available.
    """
    t = str(ticker).upper()
    if t in US_TICKERS:
        return MarketCalendarProfile(
            calendar="US market calendar / NYSE-CBOE proxy",
            timezone="America/New_York",
            typical_close_local="16:00",
            availability_policy=policy,
            market_closed_nan_reason="weekends_and_us_market_holidays",
            delay=delay,
        )
    if t in EU_TICKERS:
        return MarketCalendarProfile(
            calendar="Europe market calendar proxy",
            timezone="Europe/Paris",
            typical_close_local="17:30",
            availability_policy=policy,
            market_closed_nan_reason="weekends_and_european_market_holidays",
            delay=delay,
        )
    if t in JP_TICKERS:
        return MarketCalendarProfile(
            calendar="Japan Exchange calendar proxy",
            timezone="Asia/Tokyo",
            typical_close_local="15:00",
            availability_policy=policy,
            market_closed_nan_reason="weekends_and_japanese_market_holidays",
            delay=delay,
        )
    if t in CME_TICKERS:
        return MarketCalendarProfile(
            calendar="CME futures calendar proxy",
            timezone="America/Chicago",
            typical_close_local="16:00",
            availability_policy=policy,
            market_closed_nan_reason="futures_holidays_or_contract_specific_gaps",
            delay=delay,
        )
    return MarketCalendarProfile(
        calendar="unknown_yahoo_finance_calendar",
        timezone="UTC",
        typical_close_local="23:59",
        availability_policy=policy,
        market_closed_nan_reason="unknown_calendar_or_ticker_history_gap",
        delay=delay,
    )


def _close_time_parts(close_local: str | None) -> tuple[int, int]:
    if not close_local or close_local == "daily_settlement_varies":
        return 23, 59
    hour, minute = close_local.split(":", 1)
    return int(hour), int(minute)


def estimate_yfinance_available_at(
    timestamps: pd.Series | pd.DatetimeIndex | list[Any],
    ticker: str,
    *,
    policy: str = "market_close_plus_delay",
    delay: str = "15m",
) -> pd.Series:
    """Estimate causal availability for Yahoo daily bars.

    Parameters
    ----------
    timestamps:
        Yahoo Finance daily bar timestamps, usually UTC midnight for the market
        observation date.
    ticker:
        Yahoo ticker used to infer the exchange timezone and close time.
    policy:
        - `market_close_plus_delay` (Sprint 76C default): date at local market
          close plus delay, converted to UTC.
        - `timestamp_plus_1D_conservative`: old behavior.
    delay:
        Pandas Timedelta string added after local close.
    """
    ts = pd.to_datetime(pd.Series(timestamps), utc=True, errors="coerce")
    lag = pd.Timedelta(delay or "0s")
    if policy == "timestamp_plus_1D_conservative":
        return ts + pd.Timedelta("1D")
    if policy != "market_close_plus_delay":
        raise ValueError(f"Unknown yfinance availability policy: {policy}")

    profile = yfinance_calendar_profile(ticker, policy=policy, delay=delay)
    tz = ZoneInfo(profile.timezone)
    hour, minute = _close_time_parts(profile.typical_close_local)
    values = []
    for value in ts:
        if pd.isna(value):
            values.append(pd.NaT)
            continue
        local_date = value.date()
        local_close = pd.Timestamp(local_date).replace(hour=hour, minute=minute, second=0, microsecond=0).tz_localize(tz)
        values.append(local_close.tz_convert("UTC") + lag)
    return pd.Series(values, index=ts.index, dtype="datetime64[ns, UTC]")
