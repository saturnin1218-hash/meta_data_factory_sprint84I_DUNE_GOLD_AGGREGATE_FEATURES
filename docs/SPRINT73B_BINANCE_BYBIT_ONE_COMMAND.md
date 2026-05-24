# Sprint 73B — Binance + Bybit One-Command E2E

## Objectif

Ajouter une commande unique pour collecter, normaliser et aligner les données Binance et Bybit sans étape manuelle séparée.

## Nouvelle commande

`binance-bybit-e2e`

Elle orchestre :

1. Binance Raw → Bronze → Silver de base.
2. Bybit Raw → Bronze pour :
   - `open_interest_history`
   - `funding_history`
   - `premium_index_kline`
   - `mark_price_kline`
3. Merge PIT-safe Bybit → Silver final enrichi.

## Sémantique PIT

Le merge Bybit utilise un `merge_asof` backward-only sur `bybit_available_at` avec contrôle `negative_age_count`.

## Sorties

Silver Binance de base :

`data_silver/<SYMBOL>/<interval>/<YYYY>/<MM>/silver_merged_<SYMBOL>_<interval>_<YYYY-MM>.parquet`

Silver final enrichi Bybit :

`data_silver_bybit/<SYMBOL>/<interval>/<YYYY>/<MM>/silver_merged_<SYMBOL>_<interval>_<YYYY-MM>_bybit.parquet`

## Exemple

```powershell
python run.py binance-bybit-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-01-10 `
  --binance-datasets klines fundingRate metrics premiumIndexKlines markPriceKlines indexPriceKlines `
  --bybit-datasets open_interest_history funding_history premium_index_kline mark_price_kline `
  --raw-root data_raw_test `
  --bronze-root data_bronze_test `
  --silver-root data_silver_test `
  --output-root data_silver_bybit_test `
  --overwrite
```
