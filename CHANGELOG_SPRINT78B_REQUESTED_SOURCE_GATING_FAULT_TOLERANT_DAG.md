# Sprint 78B — Requested Source Gating & Fault-Tolerant DAG

## Objectif
Corriger deux problèmes institutionnels détectés en run réel :

1. Dune était exécuté même quand `--dune-metrics` n'était pas fourni.
2. Une erreur Dune `DuneCostGuardError` bloquait Deribit historique.

## Corrections

### Requested source gating
- `--dune-metrics` vaut désormais `None` par défaut sur `global-cross-exchange-e2e` et `institutional-full-e2e`.
- Si `--dune-metrics` est absent, Dune est marqué `skipped` et aucun appel Dune n'est effectué.
- Le manifest expose `dune_stage.requested=false`.

### Dune auto-chunking
- Ajout de `--dune-auto-chunk` activé par défaut.
- Ajout de `--no-dune-auto-chunk`.
- Les périodes Dune > `--max-dune-days-per-run` sont découpées automatiquement en chunks `[start,end)`.
- Exemple : 2023-01-01 → 2023-03-01 est découpé en chunks de 31 jours maximum.

### Fault-tolerant DAG
- Ajout de `--dune-on-error error|degraded`, par défaut `degraded`.
- Si Dune échoue et que `degraded` est actif, le pipeline continue vers Deribit en utilisant le dernier Silver disponible (`yfinance_output_root`).
- Deribit historique ne dépend plus obligatoirement de Dune.

### Deribit merge base dynamique
- Deribit historique merge maintenant sur `effective_base_root` :
  - `data_silver_global_base_dune` si Dune réussit ;
  - `data_silver_all` si Dune est absent ou dégradé.

## Validation technique
- `python -m py_compile src/meta_data_factory/cli.py` OK.
- `python run.py global-cross-exchange-e2e --help` expose :
  - `--dune-metrics`
  - `--dune-auto-chunk`
  - `--no-dune-auto-chunk`
  - `--dune-on-error`
  - `--deribit-history-mode`
