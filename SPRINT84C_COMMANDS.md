# Sprint 84C — commandes

## 1. Préflight local 84B

```powershell
python sprint84B_dune_macro_core_e2e_validate.py --root .
```

## 2. Validation SQL canonique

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

## 3. Fetch Raw si validation OK

```powershell
python run.py dune-fetch `
  --metrics bridge_flows_by_route bridge_chain_netflow dominant_destination_chain `
            stablecoin_supply_by_chain_token stablecoin_supply_chain_total `
            stablecoin_transfer_volume stablecoin_velocity `
            defi_lending_events defi_lending_protocol_summary `
            defi_lending_global_stress `
  --start 2023-01-01 `
  --end 2023-01-08 `
  --granularity 1d `
  --raw-root data_raw_dune_macro_core_84c `
  --overwrite
```

## 4. Raw vers Bronze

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
  --raw-root data_raw_dune_macro_core_84c `
  --bronze-root data_bronze_dune_macro_core_84c `
  --overwrite
```
