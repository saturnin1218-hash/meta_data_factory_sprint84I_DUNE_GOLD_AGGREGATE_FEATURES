# Sprint 75B — Global Orchestrator Hardening

Objectif : transformer `global-cross-exchange-e2e` en orchestrateur institutionnel contrôlable, relançable et gouverné, afin d'éviter les risques de chaos, collisions, lookahead, surcharge mémoire et Gold incohérent.

## Ajouts CLI

Nouveaux flags sur `global-cross-exchange-e2e` :

```powershell
--stage all|institutional-base|bybit|okx|gold
--global-guard-mode strict|audit
--allow-degraded-gold
--max-stage-memory-delta-mb <float>
--global-manifest-root manifests/global_cross_exchange
--disable-global-hardening
```

## Durcissements ajoutés

### 1. Relance par étape

L'orchestrateur peut désormais être relancé par étape :

- `--stage institutional-base`
- `--stage bybit`
- `--stage okx`
- `--stage all`

Cela évite de relancer toute la chaîne si une source externe échoue.

### 2. Guard anti-collisions globales

Après les merges cross-exchange, Sprint 75B vérifie :

- absence de colonnes `_x` / `_y` ;
- absence de colonnes temporelles non préfixées : `available_at`, `published_at`, `source_timestamp`, `effective_available_at` ;
- absence de colonnes de marché ambiguës non préfixées : `open_interest`, `funding_rate`, `mark_price`, `index_price` ;
- présence effective des artefacts Silver attendus.

En mode `strict`, ces erreurs bloquent le pipeline. En mode `audit`, elles sont seulement écrites dans le manifest.

### 3. Contrôle mémoire par stage

Chaque stage mesure le RSS avant/après :

- `institutional-base`
- `bybit`
- `okx`
- `gold`

Avec `--max-stage-memory-delta-mb`, le pipeline bloque si un stage dépasse le seuil.

### 4. Gold bloqué si Global Silver dégradé

Le Gold final n'est plus exporté si le statut global est `partial`, sauf si l'utilisateur passe explicitement :

```powershell
--allow-degraded-gold
```

Ce comportement protège les backtests et modèles ML contre des données cross-exchange incomplètes.

### 5. Manifest global d'orchestration

Chaque run écrit un manifest JSON dans :

```text
manifests/global_cross_exchange/
```

Le manifest contient :

- stage exécuté ;
- roots Raw/Bronze/Silver/Gold ;
- date tokens produits/skippés ;
- résultats Bybit/OKX ;
- contrôles de colonnes ;
- contrôles mémoire ;
- gouvernance PIT ;
- statut Gold.

## Tests

Tests ciblés ajoutés :

```text
tests/test_sprint75b_global_orchestrator_hardening.py
```

Validation locale ciblée :

```text
6 passed
```

## Commande recommandée prudente

```powershell
python run.py global-cross-exchange-e2e `
  --symbol BTCUSDT `
  --currency BTC `
  --interval 1h `
  --start 2024-05-01 `
  --end 2024-05-16 `
  --stage all `
  --global-guard-mode strict `
  --max-stage-memory-delta-mb 1500 `
  --datasets klines aggTrades bookTicker spotKlines fundingRate metrics markPriceKlines indexPriceKlines premiumIndexKlines `
  --macro-series CPIAUCSL UNRATE FEDFUNDS DGS10 `
  --macro-source AUTO `
  --macro-publication-lag 1D `
  --defillama-datasets stablecoins chain_tvl dex_volumes fees_revenue perp_volumes `
  --yfinance-tickers ^GSPC ^IXIC ^VIX DX-Y.NYB TLT GC=F CL=F ^FCHI ^GDAXI ^N225 `
  --dune-granularity 1h `
  --max-dune-queries-per-run 1 `
  --max-dune-days-per-run 15 `
  --bybit-datasets open_interest_history funding_history premium_index_kline mark_price_kline `
  --okx-datasets open_interest_history_daily mark_price_history index_price_history `
  --bookticker-streaming `
  --bookticker-fast `
  --memory-safe `
  --fetch-workers 1 `
  --bronze-workers 1 `
  --defillama-workers 1 `
  --yfinance-workers 1 `
  --overwrite
```

## Statut

Sprint 75B ne cherche pas à ajouter plus de sources. Il sécurise l'orchestration globale existante avant usage sérieux en ML/backtest.
