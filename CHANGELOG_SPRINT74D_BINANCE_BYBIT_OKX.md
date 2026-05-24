# Sprint 74D — Binance + Bybit + OKX one-command cross-exchange E2E

## Ajouts
- Nouvelle commande `binance-bybit-okx-e2e`.
- Orchestration complète :
  1. Binance Raw/Bronze/Silver de base.
  2. Bybit Raw/Bronze + merge Silver PIT-safe.
  3. OKX SAFE Raw/Bronze + merge Silver PIT-safe sur la Silver enrichie Bybit.
- Sortie finale cross-exchange dans `--output-root`.
- Racine intermédiaire Bybit optionnelle via `--bybit-output-root`; par défaut `<output-root>_bybit_base`.

## Gouvernance
- OKX historique : uniquement datasets SAFE : `open_interest_history_daily`, `mark_price_history`, `index_price_history`.
- Exclusion explicite du Silver historique : OKX funding API, OI intraday rolling, OI volume, long/short ratio, spot taker volume.
- Merge OKX backward-only sur `OKX available_at`.
- Merge Bybit backward-only sur `bybit_available_at`.

## Commande test
```powershell
python run.py binance-bybit-okx-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-05-14 `
  --end 2024-05-21 `
  --binance-datasets klines fundingRate metrics premiumIndexKlines markPriceKlines indexPriceKlines `
  --bybit-datasets open_interest_history funding_history premium_index_kline mark_price_kline `
  --okx-datasets open_interest_history_daily mark_price_history index_price_history `
  --inst-id BTC-USDT-SWAP `
  --ccy BTC `
  --index-inst-id BTC-USDT `
  --raw-root data_raw_cross_test `
  --bronze-root data_bronze_cross_test `
  --silver-root data_silver_binance_test `
  --output-root data_silver_cross_exchange_test `
  --overwrite
```
