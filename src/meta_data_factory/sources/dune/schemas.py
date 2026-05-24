from __future__ import annotations

from dataclasses import dataclass
from typing import Any

SUPPORTED_GRANULARITIES = {"1h": "hour", "hour": "hour", "4h": "hour", "1d": "day", "day": "day"}
CANONICAL_GRANULARITIES = {"hour": "1h", "1h": "1h", "4h": "4h", "day": "1d", "1d": "1d"}

DUNE_CORE_METRICS = {
    "stablecoin_net_issuance",
    "cex_stablecoin_netflow",
    "btc_cex_netflow",
    "eth_cex_netflow",
    "whale_to_cex_flow",
    # Sprint84A.1 / Bloc A — Bridge Flows production candidates.
    "bridge_inflow_usd",
    "bridge_outflow_usd",
    "net_bridge_flow_usd",
    "bridge_inflow_acceleration_usd",
    "chain_bridge_inflow_share",
    # Sprint84A.2 / Bloc B — Stablecoin Liquidity production candidates.
    "stablecoin_supply_usd",
    "stablecoin_total_supply_usd",
    "stablecoin_growth_rate_1d",
    "stablecoin_chain_dominance",
    "stablecoin_transfer_volume_usd",
    "stablecoin_velocity",
    # Sprint84A.3 / Bloc D — DeFi Leverage production candidates.
    "defi_borrow_event_count",
    "defi_repay_event_count",
    "defi_supply_event_count",
    "defi_liquidation_event_count",
    "defi_net_borrow_event_pressure",
    "defi_leverage_stress_score_proxy",
    # Sprint84C / Macro Core A-B-D semantic bundles.
    "bridge_flows_by_route",
    "bridge_chain_netflow",
    "dominant_destination_chain",
    "stablecoin_supply_by_chain_token",
    "stablecoin_supply_chain_total",
    "stablecoin_transfer_volume",
    "defi_lending_events",
    "defi_lending_protocol_summary",
    "defi_lending_global_stress",
}

# Sprint60: métrique packagée qui mutualise les scans Dune dans une seule requête.
DUNE_COREPACK_METRIC = "dune_corepack_v1"
DUNE_COST_OPTIMIZED_DEFAULT_METRICS = [DUNE_COREPACK_METRIC]

RAW_REQUIRED_COLUMNS = {
    "timestamp",
    "metric_name",
    "chain",
    "asset",
    "value",
    "unit",
    "granularity",
}

BRONZE_REQUIRED_COLUMNS = [
    "timestamp",
    "metric_name",
    "chain",
    "asset",
    "value",
    "unit",
    "granularity",
    "available_at",
    "effective_available_at",
    "_dune_query_id",
    "_dune_execution_id",
    "_dune_query_hash",
    "_dune_executed_at",
    "_dune_publication_lag",
    "_dune_source",
    "_dune_age_seconds",
]


@dataclass(frozen=True)
class DuneMetricConfig:
    metric: str
    query_id: int | None
    sql_path: str
    granularity: str = "1h"
    publication_lag: str = "4h"
    tolerance: str = "48h"
    unit: str | None = None
    # None => ne pas envoyer le champ performance; Dune choisit le tier par défaut du compte/query.
    performance: str | None = None
    description: str | None = None
    # Pour une query bundle/cost-optimized: liste des metric_name réellement produits par les rows.
    # Pour une métrique simple, vaut généralement [metric].
    output_metrics: tuple[str, ...] = ()
    # Governance metadata used to avoid hidden economic duplicates in Gold/ML.
    block: str | None = None
    layer: str | None = None
    domain: str | None = None
    family: str | None = None
    status: str = "active"
    cost_tier: str | None = None
    economic_identity: str | None = None
    # Sprint84H: metric-specific economic key for RAW/Bronze de-duplication.
    # Empty => infer from columns present in the SQL output.
    economic_identity_key: tuple[str, ...] = ()
    gold_eligible: bool = True
    ml_feature_allowed: bool = True

    def to_dict(self) -> dict:
        return {
            "metric": self.metric,
            "query_id": self.query_id,
            "sql_path": self.sql_path,
            "granularity": self.granularity,
            "publication_lag": self.publication_lag,
            "tolerance": self.tolerance,
            "unit": self.unit,
            "performance": self.performance,
            "description": self.description,
            "output_metrics": list(self.output_metrics or (self.metric,)),
            "block": self.block,
            "layer": self.layer,
            "domain": self.domain,
            "family": self.family,
            "status": self.status,
            "cost_tier": self.cost_tier,
            "economic_identity": self.economic_identity,
            "economic_identity_key": list(self.economic_identity_key),
            "gold_eligible": self.gold_eligible,
            "ml_feature_allowed": self.ml_feature_allowed,
        }
