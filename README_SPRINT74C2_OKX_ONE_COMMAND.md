# Sprint 74C.2 — OKX Silver Merge SAFE + commande unique corrigée

## Correctifs inclus

- Correction du merge OKX Silver : normalisation explicite des timestamps en `datetime64[ns, UTC]` avant `merge_asof`.
- Correction du warning pandas `Timedelta('1H')` en utilisant une tolérance lower-case (`1h`, `2h`, `36h`).
- Ajout d'une commande unique fonctionnelle : `binance-okx-e2e`.
- La commande unique exécute :
  1. Binance RAW → Bronze → Silver de base ;
  2. OKX RAW → Bronze SAFE ;
  3. OKX Silver Merge SAFE.

## Datasets OKX autorisés dans le Silver historique

Uniquement :

```text
open_interest_history_daily
mark_price_history
index_price_history
```

Sont volontairement exclus du Silver historique :

```text
funding_rate_history
open_interest_history intraday
open_interest_volume
long_short_account_ratio
spot_taker_volume
```

## Commande unique recommandée

```powershell
python run.py binance-okx-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-05-14 `
  --end 2024-05-21 `
  --binance-datasets klines fundingRate metrics premiumIndexKlines markPriceKlines indexPriceKlines `
  --okx-datasets open_interest_history_daily mark_price_history index_price_history `
  --inst-id BTC-USDT-SWAP `
  --ccy BTC `
  --index-inst-id BTC-USDT `
  --okx-period 1H `
  --raw-root data_raw_test `
  --bronze-root data_bronze_test `
  --silver-root data_silver_test `
  --output-root data_silver_okx_test `
  --overwrite
```

## Vérification

```powershell
python -c "import pandas as pd; f=r'data_silver_okx_test\BTCUSDT\1h\2024\05\silver_merged_BTCUSDT_1h_2024-05_okx.parquet'; df=pd.read_parquet(f); print(df.shape); print([c for c in df.columns if 'okx' in c])"
```

Résultat attendu : présence de colonnes `okx_*`, notamment :

```text
okx_oi_daily_contracts
okx_oi_daily_ccy
okx_oi_daily_usd
okx_mark_price_close
okx_index_price_close
```
