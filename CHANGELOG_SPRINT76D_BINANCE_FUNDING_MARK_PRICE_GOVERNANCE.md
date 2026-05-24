# Sprint 76D — Binance Funding Mark Price Governance

## Objectif

Corriger le faux signal `mark_price` 100% NaN observé dans les sorties Silver/Global Silver lorsque le dataset Binance `fundingRate` est demandé sans `markPriceKlines`.

## Problème

Les fichiers historiques Binance Vision `fundingRate` contiennent souvent `funding_rate` mais pas de `markPrice` exploitable. L'adapter Bronze conservait une colonne optionnelle `mark_price` pour compatibilité de schéma, ce qui propageait ensuite une feature totalement vide dans Silver.

## Correction

- `funding_rate` reste conservé.
- `mark_price` issu de `fundingRate` est conservé seulement s'il contient au moins une valeur non nulle.
- Si `mark_price` est 100% NaN, il est supprimé au moment du merge Silver.
- Pour obtenir une vraie série de mark price, il faut demander `markPriceKlines`, qui produit les colonnes `mark_open`, `mark_high`, `mark_low`, `mark_close`.

## Impact PIT / ML

- Aucun changement de causalité.
- `negative_age_count` reste inchangé.
- Les manifests `fully_nan_columns` ne doivent plus contenir `mark_price` dans les runs fundingRate-only.
- Réduit les fausses features éligibles ML.

## Commande recommandée pour vraie mark price

```powershell
python run.py global-cross-exchange-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-01-03 `
  --datasets klines fundingRate metrics markPriceKlines `
  --macro-series CPIAUCSL UNRATE `
  --yf-tickers ^GSPC ^VIX `
  --yfinance-availability-policy market_close_plus_delay `
  --yfinance-market-delay 15m `
  --dune-metrics stablecoin_net_issuance `
  --defillama-datasets chain_tvl `
  --stage institutional-base `
  --strict-feature-availability `
  --fail-fast `
  --memory-guard `
  --global-pit-strict `
  --parser-engine polars `
  --fetch-workers 1 `
  --bronze-workers 1 `
  --overwrite
```
