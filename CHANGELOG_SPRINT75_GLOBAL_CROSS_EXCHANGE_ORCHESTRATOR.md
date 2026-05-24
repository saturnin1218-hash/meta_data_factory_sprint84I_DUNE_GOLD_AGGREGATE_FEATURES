# Sprint 75 — Global MultiSource Institutional Orchestrator

## Objectif

Ajout d'une commande unique `global-cross-exchange-e2e` pour orchestrer le data lake institutionnel complet :

- Binance
- FRED / ALFRED
- DefiLlama
- yfinance
- Dune
- Deribit historique options, avec live context optionnel
- Bybit
- OKX SAFE
- Gold final propre

## Hiérarchie causale

La commande respecte une hiérarchie volontairement stricte :

1. construction de la base institutionnelle via `institutional-full-e2e` ;
2. enrichissement Bybit par `merge_asof` backward sur `bybit_available_at` ;
3. enrichissement OKX SAFE par `merge_asof` backward sur l'`available_at` OKX ;
4. export Gold propre uniquement depuis le Silver global final.

## Garde-fous

- `research-safe` actif par défaut ;
- `strict-feature-availability` actif par défaut ;
- DIA reste désactivé de la production ;
- OKX limité aux datasets historiques SAFE ;
- Deribit historique options reste le contexte dérivés privilégié pour la recherche/backtest ;
- Bybit et OKX sont ajoutés après la base institutionnelle pour éviter les collisions et préserver la traçabilité.

## Commande exemple

```powershell
python run.py global-cross-exchange-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-01-16 `
  --datasets klines aggTrades bookTicker spotKlines fundingRate metrics markPriceKlines indexPriceKlines premiumIndexKlines `
  --macro-series CPIAUCSL UNRATE FEDFUNDS DGS10 `
  --macro-source AUTO `
  --macro-publication-lag 1D `
  --defillama-datasets stablecoins chain_tvl perp_volumes dex_volumes fees_revenue `
  --yfinance-tickers ^GSPC ^IXIC ^VIX DX-Y.NYB TLT GC=F CL=F ^FCHI ^GDAXI ^N225 `
  --dune-granularity 1h `
  --force-dune-execute `
  --bybit-datasets open_interest_history funding_history premium_index_kline mark_price_kline `
  --okx-datasets open_interest_history_daily mark_price_history index_price_history `
  --inst-id BTC-USDT-SWAP `
  --ccy BTC `
  --index-inst-id BTC-USDT `
  --raw-root data_raw `
  --bronze-root data_bronze `
  --silver-root data_silver `
  --output-root data_silver_global_cross_exchange `
  --gold-root data_gold `
  --fetch-workers 1 `
  --bronze-workers 1 `
  --parser-engine polars `
  --parquet-engine polars `
  --bookticker-streaming `
  --bookticker-fast `
  --overwrite
```
