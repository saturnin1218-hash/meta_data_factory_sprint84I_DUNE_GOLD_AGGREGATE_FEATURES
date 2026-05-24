# Sprint 77 — Deribit Historical Options E2E Automation

## Objectif
Automatiser institutionnellement la chaîne Deribit options historiques `Raw → Bronze → Silver` afin de ne plus copier manuellement les chemins `--trade-paths` et `--bronze-paths`.

## Ajouts
- Nouvelle commande : `deribit-options-history-e2e`.
- Chaînage automatique :
  1. `fetch_deribit_options_history_trades`
  2. `write_deribit_options_history_bronze`
  3. `build_deribit_options_history_simple_silver`
- Propagation automatique des chemins Raw/Bronze/Silver.
- Flags racines harmonisés :
  - `--raw-root`
  - `--bronze-root`
  - `--silver-root`
- Reuse par couche :
  - `--reuse-raw`
  - `--reuse-bronze`
  - `--reuse-silver`
- Manifest E2E global dans `manifests/deribit_options_history_e2e/`.
- Diagnostic de gouvernance pour `deribit_opt_hist_oi`, non alimentable depuis l’endpoint trades historiques.
- Snapshot mémoire best-effort avec `--memory-guard`.

## Commande cible

```powershell
python run.py deribit-options-history-e2e `
  --currency BTC `
  --interval 1h `
  --start 2023-01-01 `
  --end 2023-03-01 `
  --raw-root data_raw_deribit_options_history `
  --bronze-root data_bronze_deribit_options_history `
  --silver-root data_silver_deribit_options_history `
  --memory-guard `
  --overwrite
```

## Gouvernance
- La couche Silver reste PIT-safe : agrégats disponibles au bar close.
- Pas de feature alpha dans ce Silver simple.
- `deribit_opt_hist_oi` est explicitement signalée comme non ML-éligible lorsqu’elle est entièrement vide, car l’endpoint `get_last_trades_by_currency_and_time` retourne des trades, pas l’open interest historique.
