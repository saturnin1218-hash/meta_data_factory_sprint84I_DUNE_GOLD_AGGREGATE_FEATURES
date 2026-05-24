# Sprint 76 — Global State Registry & Feature Governance

## Objectif

Transformer `global-cross-exchange-e2e` en orchestrateur institutionnel déterministe : chaque stage publie son état, son root de sortie, ses artefacts, sa fiabilité source et ses garde-fous. Les stages suivants ne doivent plus deviner les chemins Silver.

## Ajouts principaux

### 1. Global State Registry

Nouveau module :

```text
src/meta_data_factory/governance/global_state_registry.py
```

Il introduit :

- `GlobalStateRegistry`
- `GlobalStageState`
- `current_global_root`
- `current_date_tokens`
- `gold_ready`
- `source_reliability`
- `feature_domains`
- persistance JSON dans `--global-state-root`

Le registre est ajouté dans les manifests de `global-cross-exchange-e2e` via :

```json
"global_state_registry": {...},
"global_state_registry_path": "..."
```

### 2. Feature Governance

Nouveau module :

```text
src/meta_data_factory/governance/feature_governance.py
```

Il ajoute :

- classification par domaines : `macro`, `onchain_flow`, `deribit`, `cross_exchange_bybit`, `cross_exchange_okx`, etc.
- détection `_x` / `_y`
- blocage colonnes dangereuses non préfixées : `open_interest`, `funding_rate`, `mark_price`, `available_at`, etc.
- alerte table très large.

### 3. Correction du bug détecté en Sprint 75B

Le détecteur de Silver institutionnel reconnaît maintenant :

```text
silver_deribit_options_history_merged_<SYMBOL>_<INTERVAL>_<DATE_TOKEN>.parquet
```

Cela corrige le faux négatif :

```text
Aucun Silver institutionnel de base trouvé
```

alors que `institutional-full-e2e` avait bien produit le Silver Deribit historique.

### 4. CLI wiring renforcé

Ajout/compatibilité :

```text
--yf-tickers               alias de --yfinance-tickers
--fail-fast
--memory-guard
--global-pit-strict
--global-state-root
--feature-governance-strict
```

`--global-pit-strict` exige `--strict-feature-availability`.

## Tests

Nouveaux tests :

```text
tests/test_sprint76_global_state_registry.py
```

Validation ciblée :

```text
10 passed
```

## Commande de test recommandée

```powershell
python run.py global-cross-exchange-e2e `
  --symbol BTCUSDT `
  --interval 1h `
  --start 2024-01-01 `
  --end 2024-01-03 `
  --datasets klines fundingRate metrics `
  --macro-series CPIAUCSL UNRATE `
  --yf-tickers ^GSPC ^VIX `
  --dune-metrics stablecoin_net_issuance `
  --defillama-datasets chain_tvl `
  --deribit-datasets futures_snapshot `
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
