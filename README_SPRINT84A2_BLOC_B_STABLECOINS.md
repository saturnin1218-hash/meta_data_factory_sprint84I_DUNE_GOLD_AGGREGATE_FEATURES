# Sprint 84A.2 — Bloc B Stablecoin Liquidity Integration

This patch adds Bloc B to the existing Sprint 84A.1 Bloc A integration.

## Added Dune metrics

- `stablecoin_supply_usd`
- `stablecoin_total_supply_usd`
- `stablecoin_growth_rate_1d`
- `stablecoin_chain_dominance`
- `stablecoin_transfer_volume_usd`
- `stablecoin_velocity`

## Validated source tables

- `stablecoins_multichain.balances`
- `stablecoins_multichain.transfers`

## Canonical SQL output schema

Each metric returns:

```text
timestamp, metric_name, chain, asset, value, unit, granularity
```

## PIT governance

The SQL produces source timestamps only. The Dune Raw/Bronze layer must persist:

- `fetched_at`
- `execution_id`
- SQL hash
- rendered SQL
- source window
- `effective_available_at`

Silver merge must remain `merge_asof(direction="backward")` with negative age checks.

## Strategic meaning

Bloc B is the Crypto M2 layer:

- stablecoin supply = liquidity base;
- supply growth = liquidity expansion/contraction;
- chain dominance = liquidity concentration;
- transfer volume and velocity = activity / turnover.
