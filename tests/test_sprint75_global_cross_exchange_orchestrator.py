from __future__ import annotations

from meta_data_factory.cli import PROD_SAFE_COMMANDS, build_parser


def test_sprint75_global_cross_exchange_parser_defaults():
    parser = build_parser()
    args = parser.parse_args([
        "global-cross-exchange-e2e",
        "--symbol", "BTCUSDT",
        "--interval", "1h",
        "--start", "2024-01-01",
        "--end", "2024-01-02",
    ])
    assert args.command == "global-cross-exchange-e2e"
    assert args.strict_feature_availability is True
    assert args.research_safe is True
    assert args.memory_safe is True
    assert args.bybit_datasets == ["open_interest_history", "funding_history", "premium_index_kline", "mark_price_kline"]
    assert args.okx_datasets == ["open_interest_history_daily", "mark_price_history", "index_price_history"]
    assert args.institutional_output_root == "data_silver_global_base_deribit"
    assert args.bybit_output_root == "data_silver_global_bybit"
    assert args.output_root == "data_silver_global_cross_exchange"


def test_sprint75_global_cross_exchange_is_prod_safe_command():
    assert "global-cross-exchange-e2e" in PROD_SAFE_COMMANDS
