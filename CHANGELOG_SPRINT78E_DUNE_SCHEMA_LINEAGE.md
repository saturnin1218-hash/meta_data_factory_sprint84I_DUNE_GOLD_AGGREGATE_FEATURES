# Sprint 78E — Dune Schema Normalization & Lineage Handling

## Objectif

Rendre Dune robuste institutionnellement avant le feature engineering.

## Corrections

- Normalisation RAW Dune tolérante : alias communs (`block_time`, `date`, `amount`, `blockchain`, etc.) vers le schéma canonique.
- Les exports Dune vides sont désormais valides : un Bronze vide avec schéma canonique est écrit au lieu de lever `DuneBronzeError`.
- Remplissage contrôlé des dimensions manquantes (`metric_name`, `chain`, `asset`, `unit`, `granularity`) avec warnings de lineage.
- Isolation des erreurs Dune par métrique/date chunk : une métrique défaillante ne dégrade plus toute la source Dune si d’autres métriques sont exploitables.
- Merge Silver Dune sur les métriques disponibles uniquement ; les métriques absentes/vides sont documentées dans les diagnostics.
- Manifest enrichi avec `successful_metrics`, `failed_metrics`, `metric_chunking`, chunks, fetch, bronze et silver results.

## Effet attendu

`btc_cex_netflow` et `eth_cex_netflow` peuvent être vides ou partiellement disponibles sans bloquer `stablecoin_net_issuance`, Deribit ou le Global Registry.
