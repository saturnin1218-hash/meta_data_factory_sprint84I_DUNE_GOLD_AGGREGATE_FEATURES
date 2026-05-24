import pandas as pd

from meta_data_factory.normalization.silver_merge import SilverMergeEngine


def test_sprint72a_spot_futures_features_are_backward_only_and_causal():
    engine = SilverMergeEngine(bronze_root="unused", silver_root="unused")
    df = pd.DataFrame(
        {
            "timestamp": pd.to_datetime([
                "2024-01-01 00:59:59.999Z",
                "2024-01-01 01:59:59.999Z",
                "2024-01-01 02:59:59.999Z",
            ]),
            "symbol": ["BTCUSDT", "BTCUSDT", "BTCUSDT"],
            "close": [100.0, 110.0, 121.0],
            "volume": [10.0, 20.0, 30.0],
            "quote_asset_volume": [1000.0, 2200.0, 3630.0],
            "number_of_trades": [10, 20, 30],
            "taker_buy_base_asset_volume": [6.0, 10.0, 12.0],
            "spot_close": [99.0, 100.0, 105.0],
            "spot_volume": [5.0, 10.0, 15.0],
            "spot_quote_asset_volume": [495.0, 1000.0, 1575.0],
            "spot_number_of_trades": [5, 10, 15],
            "spot_taker_buy_base_asset_volume": [2.5, 6.0, 9.0],
            "_spot_published_at": pd.to_datetime([
                "2024-01-01 00:59:59.999Z",
                "2024-01-01 01:59:59.999Z",
                "2024-01-01 02:59:59.999Z",
            ]),
        }
    )

    out = engine._apply_spot_futures_microstructure_features(df)

    assert "feature_spot_futures_close_basis_pct" in out.columns
    assert "feature_spot_futures_taker_buy_ratio_delta" in out.columns
    assert "feature_spot_futures_return_delta_1bar" in out.columns
    assert out["feature_spot_futures_context_available"].tolist() == [True, True, True]

    # First row has no previous closed bar; this proves the return feature is
    # backward-looking rather than using a future row.
    assert pd.isna(out.loc[0, "feature_spot_futures_return_delta_1bar"])
    expected_fut_ret = 110.0 / 100.0 - 1.0
    expected_spot_ret = 100.0 / 99.0 - 1.0
    assert abs(out.loc[1, "feature_spot_futures_return_delta_1bar"] - (expected_fut_ret - expected_spot_ret)) < 1e-12


def test_sprint72a_no_spot_columns_noop():
    engine = SilverMergeEngine(bronze_root="unused", silver_root="unused")
    df = pd.DataFrame({"timestamp": pd.to_datetime(["2024-01-01 00:00:00Z"]), "close": [100.0]})
    out = engine._apply_spot_futures_microstructure_features(df)
    assert list(out.columns) == ["timestamp", "close"]
