# Sprint 84C.1 — commandes

## 1. Vérifier localement

```powershell
python sprint84B_dune_macro_core_e2e_validate.py --root .
python sprint84C_check_canonical_sql.py --root .
```

## 2. IMPORTANT: refaire le RAW car les anciens raw contiennent les anciens metric_name

```powershell
$env:DUNE_API_KEY="TA_CLE_DUNE"

python run.py dune-fetch `
  --metrics bridge_flows_by_route bridge_chain_netflow dominant_destination_chain `
            stablecoin_supply_by_chain_token stablecoin_supply_chain_total `
            stablecoin_transfer_volume stablecoin_velocity `
            defi_lending_events defi_lending_protocol_summary `
            defi_lending_global_stress `
  --start 2023-01-01 `
  --end 2023-01-08 `
  --granularity 1d `
  --raw-root data_raw_dune_macro_core_84c1 `
  --overwrite `
  --force-dune-execute
```

## 3. Raw vers Bronze

```powershell
python run.py dune-raw-to-bronze `
  --metrics bridge_flows_by_route bridge_chain_netflow dominant_destination_chain `
            stablecoin_supply_by_chain_token stablecoin_supply_chain_total `
            stablecoin_transfer_volume stablecoin_velocity `
            defi_lending_events defi_lending_protocol_summary `
            defi_lending_global_stress `
  --start 2023-01-01 `
  --end 2023-01-08 `
  --granularity 1d `
  --raw-root data_raw_dune_macro_core_84c1 `
  --bronze-root data_bronze_dune_macro_core_84c1 `
  --overwrite
```
