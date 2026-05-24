# Changelog — Sprint 84A.2 Bloc B Stablecoin Liquidity

Added Bloc B stablecoin liquidity integration on top of Sprint 84A.1 Bloc A bridge flows.

## Added

- Six Dune SQL templates under `config/dune/sql/`.
- Six metric declarations in `config/dune/dune_metrics.yml`.
- Feature registry family `dune_stablecoin_liquidity`.
- Raw data catalog entry `dune_stablecoin_liquidity`.
- Dedicated README for Bloc B integration.

## Source tables

- `stablecoins_multichain.balances`
- `stablecoins_multichain.transfers`

## Metrics

- `stablecoin_supply_usd`
- `stablecoin_total_supply_usd`
- `stablecoin_growth_rate_1d`
- `stablecoin_chain_dominance`
- `stablecoin_transfer_volume_usd`
- `stablecoin_velocity`

## Governance

All metrics are declared PIT-compatible only when the Dune Bronze layer persists `fetched_at`, execution metadata and performs backward/asof Silver merges.
