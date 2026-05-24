# Sprint 84A.1 — Bloc A Bridge Flows integration

Adds Dune Bridge Flow metrics to the existing Dune framework.

## Added Dune metrics

- bridge_inflow_usd
- bridge_outflow_usd
- net_bridge_flow_usd
- bridge_inflow_acceleration_usd
- chain_bridge_inflow_share

## Source table

- bridges_evms.flows

Validated columns from Sprint 82B.2:

- deposit_block_time
- deposit_chain
- withdrawal_chain
- amount_usd

## PIT policy

Uses the existing Dune Raw → Bronze → Silver path. Silver integration remains backward/asof with reconstructed availability and non-negative age checks.
