# Sprint 76C — Microstructure / Market Calendar PIT Refinement

## Objectif

Corriger le modèle yfinance daily trop conservateur (`timestamp + 1D`) qui produisait des colonnes `yf_*` entièrement vides sur les fenêtres crypto intraday courtes, tout en conservant une stricte causalité PIT.

## Changements principaux

- Ajout de `meta_data_factory.governance.market_calendar`.
- Nouveau calcul causal `market_close_plus_delay` :
  - US equities / VIX : 16:00 America/New_York + 15 minutes.
  - Europe : 17:30 Europe/Paris + 15 minutes.
  - Japon : 15:00 Asia/Tokyo + 15 minutes.
  - CME proxy : 16:00 America/Chicago + 15 minutes.
- Ancienne politique conservatrice toujours disponible : `timestamp_plus_1D_conservative`.
- yfinance Raw/Bronze normalise désormais `published_at` / `available_at` avec la politique Sprint 76C.
- yfinance Silver recalcule `yf_effective_available_at` à partir de la politique marché, même si un ancien cache Bronze utilisait `timestamp + 1D`.
- Ajout des flags CLI :
  - `--yfinance-availability-policy market_close_plus_delay|timestamp_plus_1D_conservative`
  - `--yfinance-market-delay 15m`
- Ajout d’un bloc `completeness` dans le manifest yfinance Silver :
  - `fully_nan_columns`
  - `nan_fraction_by_column`

## Impact attendu

Sur un run `2024-01-01 -> 2024-01-03`, le close yfinance du 2024-01-02 devient disponible après la clôture US du 2024-01-02 vers 21:15 UTC, au lieu du 2024-01-03 00:00 UTC. Cela doit réduire les colonnes `yf_gspc_*` / `yf_vix_*` 100% NaN sans introduire de lookahead.

## Gouvernance

Le merge reste strictement `backward_asof_only`. Toute ligne yfinance utilisée doit avoir :

```text
 yf_effective_available_at <= timestamp crypto
```

`negative_age_count` doit rester égal à 0.
