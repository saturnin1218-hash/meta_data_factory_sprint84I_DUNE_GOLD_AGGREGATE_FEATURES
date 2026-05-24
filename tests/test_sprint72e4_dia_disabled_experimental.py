from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from meta_data_factory.cli import build_parser
from meta_data_factory.sources.dia_top_venues.features import merge_cross_exchange_features_to_gold


def test_sprint72e4_dia_fetch_is_experimental_opt_in_flag():
    parser = build_parser()
    args = parser.parse_args(["dia-top-venues-fetch", "--symbol", "BTCUSDT"])
    assert getattr(args, "enable_dia_experimental") is False
    args2 = parser.parse_args(["dia-top-venues-fetch", "--symbol", "BTCUSDT", "--enable-dia-experimental"])
    assert getattr(args2, "enable_dia_experimental") is True


def test_sprint72e4_cross_exchange_gold_merge_disabled_by_default(tmp_path: Path):
    pytest.importorskip("pyarrow")
    gold = tmp_path / "gold.parquet"
    bronze_root = tmp_path / "bronze"
    bx_dir = bronze_root / "dia_top_venues" / "BTCUSDT"
    bx_dir.mkdir(parents=True)
    pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-01-01 01:00Z"]),
        "decision_timestamp": pd.to_datetime(["2024-01-01 01:00Z"]),
        "close": [100.0],
    }).to_parquet(gold, index=False)
    pd.DataFrame({
        "source_group": ["top_venue"],
        "venue": ["binance"],
        "asset": ["BTCUSDT"],
        "mid": [100.0],
        "available_at": pd.to_datetime(["2024-01-01 00:59Z"]),
    }).to_parquet(bx_dir / "bronze_dia_top_venues.parquet", index=False)

    with pytest.raises(RuntimeError, match="disabled for production Gold"):
        merge_cross_exchange_features_to_gold(
            gold_path=gold,
            bronze_root=bronze_root,
            symbol="BTCUSDT",
            output_path=tmp_path / "out.parquet",
            overwrite=True,
        )


def test_sprint72e4_cross_exchange_can_be_reenabled_for_sandbox(tmp_path: Path):
    pytest.importorskip("pyarrow")
    gold = tmp_path / "gold.parquet"
    bronze_root = tmp_path / "bronze"
    bx_dir = bronze_root / "dia_top_venues" / "BTCUSDT"
    bx_dir.mkdir(parents=True)
    pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-01-01 01:00Z"]),
        "decision_timestamp": pd.to_datetime(["2024-01-01 01:00Z"]),
        "close": [100.0],
    }).to_parquet(gold, index=False)
    pd.DataFrame({
        "source_group": ["top_venue", "top_venue"],
        "venue": ["binance", "bybit"],
        "asset": ["BTCUSDT", "BTCUSDT"],
        "mid": [100.0, 101.0],
        "available_at": pd.to_datetime(["2024-01-01 00:59Z", "2024-01-01 00:59Z"]),
    }).to_parquet(bx_dir / "bronze_dia_top_venues.parquet", index=False)

    res = merge_cross_exchange_features_to_gold(
        gold_path=gold,
        bronze_root=bronze_root,
        symbol="BTCUSDT",
        output_path=tmp_path / "out.parquet",
        enable_dia_experimental_features=True,
        overwrite=True,
    )
    assert res.status == "passed"
    assert Path(res.output_path).exists()
