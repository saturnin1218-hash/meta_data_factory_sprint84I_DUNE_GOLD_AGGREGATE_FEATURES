from pathlib import Path

import pandas as pd
import pytest
import importlib.util

PYARROW_AVAILABLE = importlib.util.find_spec("pyarrow") is not None

from meta_data_factory.gold.dune_macro_gold import DuneGoldAggregator



@pytest.mark.skipif(not PYARROW_AVAILABLE, reason="pyarrow required")
def test_sprint84i_dune_gold_aggregates_compact_wide_silver(tmp_path: Path):
    silver_root = tmp_path / "data_silver_dune"
    out_root = tmp_path / "data_gold_dune"
    in_dir = silver_root / "BTCUSDT" / "1h" / "2024" / "01"
    in_dir.mkdir(parents=True)
    timestamps = pd.date_range("2024-01-01", periods=4, freq="1h", tz="UTC")
    df = pd.DataFrame(
        {
            "timestamp": timestamps,
            "close": [1, 2, 3, 4],
            "dune_bridge_chain_netflow_arbitrum_net_bridge_flow_usd_value": [1.0, 2.0, None, -4.0],
            "dune_bridge_chain_netflow_base_net_bridge_flow_usd_value": [3.0, None, 5.0, -6.0],
            "dune_stablecoin_velocity_arbitrum_usdc_value": [0.5, 0.7, None, 0.2],
            "dune_stablecoin_velocity_tron_usdt_value": [1.5, 1.7, 1.9, None],
        }
    )
    input_path = in_dir / "silver_dune_merged_BTCUSDT_1h_2024-01.parquet"
    df.to_parquet(input_path, index=False)

    res = DuneGoldAggregator(silver_dune_root=silver_root, output_root=out_root).build_symbol_period(
        symbol="BTCUSDT",
        interval="1h",
        date_token="2024-01",
        metrics=["bridge_chain_netflow", "stablecoin_velocity"],
        overwrite=True,
    )
    assert res.row_count == 4
    assert res.feature_count > 10
    gold = pd.read_parquet(res.output_path)
    assert "gold_dune_bridge_chain_netflow_value_sum" in gold.columns
    assert "gold_dune_bridge_flow_abs_total" in gold.columns
    assert "gold_dune_stablecoin_liquidity_mean" in gold.columns
    assert list(gold["gold_dune_bridge_chain_netflow_value_sum"]) == [4.0, 2.0, 5.0, -10.0]
    assert gold["gold_dune_bridge_chain_netflow_non_null_count"].tolist() == [2, 1, 1, 2]
    assert Path(res.manifest_path).exists()


@pytest.mark.skipif(not PYARROW_AVAILABLE, reason="pyarrow required")
def test_sprint84i_dune_gold_reuse(tmp_path: Path):
    silver_root = tmp_path / "data_silver_dune"
    out_root = tmp_path / "data_gold_dune"
    in_dir = silver_root / "BTCUSDT" / "1h" / "2024" / "01"
    in_dir.mkdir(parents=True)
    pd.DataFrame(
        {
            "timestamp": pd.date_range("2024-01-01", periods=2, freq="1h", tz="UTC"),
            "dune_bridge_chain_netflow_arbitrum_net_bridge_flow_usd_value": [1.0, 2.0],
        }
    ).to_parquet(in_dir / "silver_dune_merged_BTCUSDT_1h_2024-01.parquet", index=False)
    engine = DuneGoldAggregator(silver_dune_root=silver_root, output_root=out_root)
    first = engine.build_symbol_period(symbol="BTCUSDT", interval="1h", date_token="2024-01", metrics=["bridge_chain_netflow"], overwrite=True)
    second = engine.build_symbol_period(symbol="BTCUSDT", interval="1h", date_token="2024-01", metrics=["bridge_chain_netflow"], reuse_gold=True)
    assert first.output_path == second.output_path
    assert second.reused is True


def test_sprint84i_metric_aggregate_math_without_parquet():
    from meta_data_factory.gold.dune_macro_gold import _add_metric_aggregates
    src = pd.DataFrame({
        "dune_bridge_chain_netflow_a_value": [1.0, -2.0],
        "dune_bridge_chain_netflow_b_value": [3.0, None],
    })
    out = pd.DataFrame({"timestamp": pd.date_range("2024-01-01", periods=2, freq="1h", tz="UTC")})
    diag = _add_metric_aggregates(out, src, "bridge_chain_netflow", list(src.columns))
    assert diag["status"] == "ok"
    assert out["gold_dune_bridge_chain_netflow_value_sum"].tolist() == [4.0, -2.0]
    assert out["gold_dune_bridge_chain_netflow_value_abs_sum"].tolist() == [4.0, 2.0]
    assert out["gold_dune_bridge_chain_netflow_non_null_count"].tolist() == [2, 1]
