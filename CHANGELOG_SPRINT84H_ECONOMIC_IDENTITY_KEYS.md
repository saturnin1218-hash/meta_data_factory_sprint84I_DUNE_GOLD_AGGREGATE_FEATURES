# Sprint 84H — Dune Economic Identity Keys

## Objectif
Stabiliser le moteur Dune append-only multi-métriques en remplaçant la clé universelle trop faible `timestamp + metric_name + chain + asset` par une clé économique dynamique par métrique.

## Changements
- Ajout de `economic_identity_key` dans `DuneMetricConfig` et dans le loader YAML.
- Déduction automatique de la clé économique depuis les colonnes disponibles : `timestamp`, `metric_name`, `granularity`, `chain`, `asset`, `source_chain`, `destination_chain`, `protocol`, `event_type`, etc.
- Déduplication RAW/Bronze non bloquante quand les doublons proviennent de fenêtres chevauchantes.
- Déduplication append-only basée sur `economic_identity_key`.
- Manifest Bronze enrichi : `economic_identity_key`, `duplicate_count_before_economic_dedup`, `deduplicated_raw_count`.
- Cache policy passée à `dune_bronze_cache_v3_economic_identity_window_append_only`.

## Validation
- Tests Dune ciblés : 36 passed, 1 skipped.
