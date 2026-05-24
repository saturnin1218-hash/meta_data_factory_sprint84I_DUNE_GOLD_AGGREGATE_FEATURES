from __future__ import annotations

import pandas as pd

from meta_data_factory.sources.dia_top_venues.features import add_cross_exchange_features


def test_sprint72e_cross_exchange_features_backward_asof():
    gold = pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-01-01 01:00Z", "2024-01-01 02:00Z"]),
        "decision_timestamp": pd.to_datetime(["2024-01-01 01:00Z", "2024-01-01 02:00Z"]),
        "close": [100.0, 101.0],
    })
    bronze = pd.DataFrame({
        "source_group": ["top_venue", "top_venue", "top_venue", "top_venue"],
        "venue": ["binance", "bybit", "binance", "bybit"],
        "asset": ["BTCUSDT", "BTCUSDT", "BTCUSDT", "BTCUSDT"],
        "mid": [100.0, 101.0, 110.0, 111.0],
        "price": [None, None, None, None],
        "available_at": pd.to_datetime(["2024-01-01 00:59Z", "2024-01-01 00:59Z", "2024-01-01 02:01Z", "2024-01-01 02:01Z"]),
    })
    out, meta = add_cross_exchange_features(gold, bronze, symbol="BTCUSDT")
    assert meta["status"] == "passed"
    assert out.loc[0, "feature_price_consensus_count"] == 2
    assert out.loc[1, "feature_price_consensus_count"] == 2
    # Future 02:01 snapshots must not leak into the 02:00 decision row.
    assert abs(out.loc[1, "feature_global_mid_price"] - 100.5) < 1e-9


def test_sprint72e_cross_exchange_features_no_schema_explosion():
    gold = pd.DataFrame({"timestamp": pd.to_datetime(["2024-01-01 01:00Z"]), "decision_timestamp": pd.to_datetime(["2024-01-01 01:00Z"])})
    bronze = pd.DataFrame({
        "source_group": ["top_venue", "top_venue"],
        "venue": ["binance", "okx"],
        "asset": ["BTCUSDT", "BTCUSDT"],
        "mid": [100.0, 100.2],
        "available_at": pd.to_datetime(["2024-01-01 00:59Z", "2024-01-01 00:59Z"]),
    })
    out, _ = add_cross_exchange_features(gold, bronze, symbol="BTCUSDT")
    assert "feature_exchange_dispersion_pct" in out.columns
    assert not any(c.startswith("_cx_") for c in out.columns)
