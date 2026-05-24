from __future__ import annotations

import pandas as pd

from meta_data_factory.normalization.silver_merge import SilverMergeEngine
from meta_data_factory.sources.dia import build_token_price_url, normalize_dia_price_payload


def test_sprint72c_cross_exchange_features_are_same_row_and_backward_only():
    engine = SilverMergeEngine()
    df = pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-01-01 00:59:59.999Z", "2024-01-01 01:59:59.999Z", "2024-01-01 02:59:59.999Z"], utc=True),
        "symbol": ["BTCUSDT", "BTCUSDT", "BTCUSDT"],
        "close": [100.0, 110.0, 121.0],
        "book_mid_price": [100.0, 110.0, 121.0],
        "book_spread": [0.5, 0.4, 0.6],
        "book_imbalance": [0.10, -0.20, 0.30],
        "dia_price": [99.0, 109.0, 120.0],
        "dia_vwap": [98.0, 108.0, 119.0],
        "dia_effective_available_at": pd.to_datetime(["2024-01-01 00:59:59.999Z", "2024-01-01 01:59:59.999Z", "2024-01-01 02:59:59.999Z"], utc=True),
        "bybit_mid_price": [100.5, 109.5, 121.5],
        "bybit_spread": [0.4, 0.4, 0.5],
        "bybit_book_imbalance": [0.05, -0.10, 0.10],
        "okx_mid_price": [99.5, 111.0, 120.5],
    })
    out = engine._apply_cross_exchange_context_features(df)

    assert "feature_cross_exchange_dia_price_delta_pct" in out.columns
    assert "feature_cross_exchange_price_dispersion_pct" in out.columns
    assert "feature_cross_exchange_bybit_spread_delta" in out.columns
    assert "feature_cross_exchange_bybit_imbalance_delta" in out.columns
    assert out["feature_cross_exchange_context_available"].tolist() == [True, True, True]

    expected_delta = (100.0 - 99.0) / 99.0
    assert abs(out.loc[0, "feature_cross_exchange_dia_price_delta_pct"] - expected_delta) < 1e-12
    # Backward-only: first row has no previous DIA return, second row uses row 0 and row 1 only.
    assert pd.isna(out.loc[0, "feature_cross_exchange_dia_return_1bar"])
    expected_dia_ret = 109.0 / 99.0 - 1.0
    assert abs(out.loc[1, "feature_cross_exchange_dia_return_1bar"] - expected_dia_ret) < 1e-12


def test_sprint72c_dia_payload_normalization_is_utc_and_stable():
    payload = {"Price": "42000.5", "VWAP": "41990", "Volume": "123.4", "Time": "2024-01-01T00:00:00Z"}
    df = normalize_dia_price_payload(payload, symbol="btcusdt")
    assert df.loc[0, "symbol"] == "BTCUSDT"
    assert float(df.loc[0, "dia_price"]) == 42000.5
    assert str(df["dia_effective_available_at"].dtype).endswith("UTC]")
    assert build_token_price_url("BTC", "USD").endswith("/assetQuotation/BTC/USD")
