# Sprint 78C — Dune Cost Guard Resolution

## Objectif
Corriger le dernier blocage Dune détecté après Sprint 78B :

- période > 31 jours correctement chunkée ;
- plusieurs métriques Dune ne doivent plus échouer avec `max_dune_queries_per_run=1` ;
- Dune ne doit pas relancer tout l'upstream pour chaque chunk ;
- Deribit doit continuer même si Dune passe en degraded mode.

## Correction principale
`_run_dune_stage_requested_only` fonctionne maintenant en 3 temps :

1. gating strict : si `--dune-metrics` est absent, Dune est skipped ;
2. matérialisation Raw/Bronze par chunks de dates et par batch de métriques ;
3. merge Silver Dune unique par mois avec toutes les métriques demandées.

## Comportement attendu
Une commande 2 mois avec 3 métriques Dune et `max_dune_queries_per_run=1` exécute :

- janvier, métrique 1 ;
- janvier, métrique 2 ;
- janvier, métrique 3 ;
- février, métrique 1 ;
- février, métrique 2 ;
- février, métrique 3 ;
- puis merge mensuel Dune avec les 3 métriques.

## Gouvernance
Le manifest Dune inclut maintenant :

- `date_chunks`
- `metric_batch_size`
- `fetch_results`
- `bronze_results`
- `silver_results`
- `credit_guardrails`

## Note
`--force-dune-execute` reste disponible pour forcer un mode bulk, mais n'est plus nécessaire pour un run institutionnel normal.
