# Sprint 84F.1 — Dune 4h Granularity Hotfix

## Objectif
Corriger l'orchestrateur incrémental Dune Sprint84F pour accepter réellement la granularité `4h` dans le CLI, le planner, le fetch SQL direct, le Bronze et le dry-run.

## Changements
- Ajout de `4h` dans les choix CLI Dune (`dune-incremental-e2e`, `dune-fetch`, `dune-raw-to-bronze`, `dune-silver-merge`, orchestrateurs globaux avec `--dune-granularity`).
- Ajout de `4h` dans `SUPPORTED_GRANULARITIES`, mappée côté Dune/Trino sur `hour` pour compatibilité SQL.
- Ajout d'un rendu SQL spécial pour les fenêtres multi-heures :
  - `date_trunc('{{granularity}}', block_time)` devient un bucket déterministe de 4 heures.
  - la colonne de sortie reste `granularity = '4h'`.
- Correction des templates SQL Dune Sprint84C pour utiliser `{{output_granularity}}` dans la colonne `granularity`.
- Tolérance Bronze explicite pour `4h`.
- Ajout de tests Sprint84F.1.

## Validation
- `pytest` Dune ciblé : `30 passed, 1 skipped`.
- `python run.py dune-incremental-e2e ... --granularity 4h --dry-run-plan` validé.
