# Sprint 78D — Dune Metric Chunking CLI Wiring

## Objectif
Rendre le chunking métrique Dune réellement accessible depuis le CLI.

## Ajouts

- `--dune-metric-chunking`
- `--no-dune-metric-chunking`

Commandes couvertes :

- `global-cross-exchange-e2e`
- `institutional-full-e2e`

## Comportement

Par défaut, le chunking métrique reste activé pour respecter :

- `--max-dune-queries-per-run`
- `--max-dune-days-per-run`

Exemple : avec 3 métriques Dune et `--max-dune-queries-per-run 1`, le pipeline exécute 3 batches d'une métrique par date chunk, puis réalise un merge Silver commun.

## Gouvernance

Les manifests Dune incluent maintenant :

- `metric_chunking`
- `metric_batch_size`
- `date_chunks`
- `credit_guardrails`

