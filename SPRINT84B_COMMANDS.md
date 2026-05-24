# Sprint 84B — commandes de test

pip install pyyaml requests pandas python-dotenv

python sprint84B_dune_macro_core_e2e_validate.py --root .

$env:DUNE_API_KEY="TA_CLE_DUNE"

python run.py dune-sql-validate `
  --metrics bridge_flows_by_route bridge_chain_netflow dominant_destination_chain stablecoin_supply_by_chain_token stablecoin_supply_chain_total stablecoin_transfer_volume stablecoin_velocity defi_lending_events defi_lending_protocol_summary defi_lending_global_stress `
  --start 2023-01-01 `
  --end 2023-01-08 `
  --granularity 1d
