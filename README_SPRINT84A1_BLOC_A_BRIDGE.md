# Sprint 84A.1 — Bloc A Bridge Flows

This patch integrates Bloc A into the existing Dune framework only. Blocs B and D are intentionally untouched.

## Run only Bloc A Dune fetch/bronze/silver

```powershell
$env:DUNE_API_KEY="YOUR_KEY"

python run.py binance-macro-defillama-yfinance-dune-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2023-01-01 `
  --end 2023-01-08 `
  --datasets klines fundingRate metrics `
  --macro-series CPIAUCSL UNRATE DGS10 `
  --macro-source AUTO `
  --defillama-datasets stablecoins chain_tvl `
  --yfinance-tickers ^GSPC ^IXIC ^VIX DX-Y.NYB TLT GC=F CL=F `
  --dune-metrics bridge_inflow_usd bridge_outflow_usd net_bridge_flow_usd bridge_inflow_acceleration_usd chain_bridge_inflow_share `
  --dune-granularity 1d `
  --dune-mode sql-direct `
  --dune-api-key $env:DUNE_API_KEY `
  --max-dune-queries-per-run 5 `
  --max-dune-days-per-run 7 `
  --force-dune-execute `
  --raw-root data_raw `
  --bronze-root data_bronze `
  --silver-root data_silver `
  --output-root data_silver_all_final `
  --fetch-workers 1 `
  --bronze-workers 1 `
  --overwrite
```

## Notes

- This first integration uses one SQL per bridge feature to avoid changing the core bundle mechanics.
- The Dune SQL returns the canonical schema: `timestamp, metric_name, chain, asset, value, unit, granularity`.
- Existing Bronze/Silver Dune logic handles lineage, execution id, SQL hash and PIT merge.
