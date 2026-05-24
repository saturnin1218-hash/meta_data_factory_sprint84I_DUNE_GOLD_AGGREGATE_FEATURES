# Sprint 84C — Canonical SQL Governance Refactor

Objectif:
- Rendre les SQL Dune Macro Core compatibles avec `dune-sql-validate`.
- Respecter les tokens obligatoires:
  - `{{start_date}}`
  - `{{end_date}}`
  - `{{granularity}}`
- Retourner le schéma canonique:
  - `timestamp`
  - `metric_name`
  - `asset`
  - `chain`
  - `value`
  - `unit`
  - `granularity`

Blocs couverts:
- Bloc A — Bridge Flows
- Bloc B — Stablecoin Liquidity
- Bloc D — DeFi Leverage

Commande de validation:

```powershell
python run.py dune-sql-validate `
  --metrics bridge_flows_by_route bridge_chain_netflow dominant_destination_chain `
            stablecoin_supply_by_chain_token stablecoin_supply_chain_total `
            stablecoin_transfer_volume stablecoin_velocity `
            defi_lending_events defi_lending_protocol_summary `
            defi_lending_global_stress `
  --start 2023-01-01 `
  --end 2023-01-08 `
  --granularity 1d
```
