from __future__ import annotations

from meta_data_factory.cli import _existing_silver_date_tokens, build_parser
from meta_data_factory.governance.feature_governance import audit_columns, classify_feature_domains
from meta_data_factory.governance.global_state_registry import GlobalStateRegistry, default_source_reliability


def test_sprint76_parser_accepts_cli_aliases_and_registry_args():
    parser = build_parser()
    args = parser.parse_args([
        "global-cross-exchange-e2e",
        "--symbol", "BTCUSDT",
        "--interval", "1h",
        "--start", "2024-01-01",
        "--end", "2024-01-03",
        "--yf-tickers", "^GSPC", "^VIX",
        "--fail-fast",
        "--memory-guard",
        "--global-pit-strict",
        "--global-state-root", "manifests/state_test",
    ])
    assert args.yfinance_tickers == ["^GSPC", "^VIX"]
    assert args.fail_fast is True
    assert args.memory_guard is True
    assert args.global_pit_strict is True
    assert args.global_state_root == "manifests/state_test"


def test_sprint76_registry_roundtrip_and_current_root(tmp_path):
    registry = GlobalStateRegistry(
        command="global-cross-exchange-e2e",
        symbol="BTCUSDT",
        interval="1h",
        start="2024-01-01",
        end="2024-01-03",
        requested_date_tokens=["2024-01"],
        source_reliability=default_source_reliability(),
    )
    registry.register_stage(
        name="institutional-base",
        status="ok",
        input_root="data_silver_global_base_dune",
        output_root="data_silver_global_base_deribit",
        date_tokens=["2024-01"],
        artifacts=["artifact.parquet"],
        reliability="core_pit_safe",
    )
    path = registry.write(tmp_path / "state.json")
    restored = GlobalStateRegistry.read(path)
    assert restored.current_global_root == "data_silver_global_base_deribit"
    assert restored.current_date_tokens == ["2024-01"]
    assert restored.stages["institutional-base"].artifacts == ["artifact.parquet"]
    assert restored.global_status == "ok"


def test_sprint76_existing_tokens_detects_deribit_options_history_output(tmp_path):
    path = tmp_path / "BTCUSDT" / "1h" / "2024" / "01" / "silver_deribit_options_history_merged_BTCUSDT_1h_2024-01.parquet"
    path.parent.mkdir(parents=True)
    path.write_bytes(b"placeholder")
    existing, skipped = _existing_silver_date_tokens(tmp_path, "BTCUSDT", "1h", ["2024-01", "2024-02"])
    assert existing == ["2024-01"]
    assert skipped == ["2024-02"]


def test_sprint76_feature_governance_domains_and_collision_errors():
    cols = [
        "timestamp",
        "binance_open_interest",
        "macro_CPIAUCSL",
        "yf_GSPC_close",
        "dune_stablecoin_net_issuance",
        "deribit_options_trade_count",
        "bybit_open_interest",
        "okx_mark_price",
        "mark_price_x",
    ]
    report = audit_columns(cols, strict=True).to_dict()
    assert report["status"] == "error"
    assert "mark_price_x" in report["collision_columns"]
    domains = classify_feature_domains(cols)
    assert "macro" in domains
    assert "onchain_flow" in domains
    assert "cross_exchange_bybit" in domains
