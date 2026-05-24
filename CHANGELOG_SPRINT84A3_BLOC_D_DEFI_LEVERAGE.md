# Changelog — Sprint 84A.3 Bloc D DeFi Leverage

## Added

- Intégration production candidate du Bloc D DeFi Leverage.
- 6 nouvelles métriques Dune configurées.
- 6 SQL Dune au schéma canonique `timestamp, metric_name, chain, asset, value, unit, granularity`.
- Entrées feature registry pour `dune_defi_leverage`.
- Entrée raw data catalog pour les tables Aave V2, Compound V2, Morpho Blue et Spark.
- Ajout des métriques DeFi leverage à `DUNE_CORE_METRICS`.

## Governance

- Les métriques sont PIT compatibles via la couche Dune existante : `available_at`, `effective_available_at`, `_dune_execution_id`, `_dune_query_hash`.
- Les features sont counts-based pour éviter les erreurs de normalisation cross-token.

## Deferred

- USD normalization.
- Token decimals.
- Stablecoin-only borrow filter.
- Collateral composition normalized features.
