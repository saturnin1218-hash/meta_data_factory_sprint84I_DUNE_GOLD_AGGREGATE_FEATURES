from __future__ import annotations

from pathlib import Path

from meta_data_factory.sources.dune.config import load_dune_config, select_metrics


def test_sprint84d_unified_config_keeps_legacy_and_macro_core_metrics() -> None:
    cfg = load_dune_config("config/dune/dune_metrics.yml")
    required = {
        "dune_corepack_v1",
        "btc_cex_netflow",
        "eth_cex_netflow",
        "stablecoin_net_issuance",
        "cex_stablecoin_netflow",
        "whale_to_cex_flow",
        "bridge_flows_by_route",
        "bridge_chain_netflow",
        "stablecoin_supply_chain_total",
        "stablecoin_velocity",
        "defi_lending_global_stress",
    }
    assert required.issubset(cfg.keys())


def test_sprint84d_sql_file_is_resolved_to_sql_directory() -> None:
    cfg = load_dune_config("config/dune/dune_metrics.yml")
    metric = cfg["bridge_flows_by_route"]
    assert metric.sql_path.endswith("config/dune/sql/bridge_flows_by_route.sql")
    assert Path(metric.sql_path).exists()


def test_sprint84d_governance_fields_prevent_hidden_economic_duplicates() -> None:
    cfg = load_dune_config("config/dune/dune_metrics.yml")
    stablecoin_flow = cfg["stablecoin_net_issuance"]
    stablecoin_stock = cfg["stablecoin_supply_chain_total"]
    assert stablecoin_flow.domain == stablecoin_stock.domain == "stablecoin_liquidity"
    assert stablecoin_flow.family == "net_issuance_flow"
    assert stablecoin_stock.family == "stock"
    assert stablecoin_flow.economic_identity != stablecoin_stock.economic_identity
    assert stablecoin_flow.layer == "slow_macro"
    assert stablecoin_stock.layer == "slow_macro"


def test_sprint84d_select_metrics_supports_legacy_and_new_blocks_together() -> None:
    cfg = load_dune_config("config/dune/dune_metrics.yml")
    selected = select_metrics(cfg, ["btc_cex_netflow", "bridge_chain_netflow", "defi_lending_global_stress"])
    assert [m.metric for m in selected] == ["btc_cex_netflow", "bridge_chain_netflow", "defi_lending_global_stress"]
    assert selected[0].domain == "cex_flows"
    assert selected[1].domain == "bridge_flows"
    assert selected[2].domain == "defi_leverage"
