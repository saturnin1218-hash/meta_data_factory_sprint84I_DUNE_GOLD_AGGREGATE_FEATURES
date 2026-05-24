# Sprint 84E — Dune Bronze Strict Cache

## Objectif

Rendre `--reuse-bronze` strict et institutionnel pour les partitions Bronze Dune, afin d'éviter la réutilisation silencieuse d'un Bronze obsolète après changement de SQL, config métrique, RAW, fenêtre temporelle, granularité ou version de schéma.

## Changements principaux

### 1. Fingerprint strict Bronze Dune

Ajout d'un fingerprint structuré dans chaque manifest Bronze Dune :

- `bronze_cache_policy_version`
- `bronze_fingerprint_hash`
- `bronze_fingerprint.components`

Le fingerprint couvre :

- version de politique cache : `dune_bronze_cache_v1_strict` ;
- version de schéma Bronze : `dune_bronze_v1` ;
- source et metric ;
- `output_metrics` ;
- `start`, `end`, `granularity` ;
- configuration complète de la métrique Dune ;
- chemin SQL et hash SHA-256 du SQL ;
- chemin RAW, hash RAW et hash du manifest RAW ;
- `query_id`, `query_hash`, `execution_id` RAW ;
- `publication_lag` et `tolerance`.

### 2. `--reuse-bronze` devient strict

Avant Sprint84E, `reuse_bronze=True` skippait si le fichier Bronze et son manifest existaient.

Désormais :

- le RAW manifest est relu ;
- le fingerprint attendu est recalculé ;
- le fingerprint existant dans le manifest Bronze est comparé ;
- le skip est autorisé uniquement si les fingerprints correspondent exactement ;
- sinon le pipeline échoue explicitement avec `DuneBronzeError`.

### 3. Protection contre les caches périmés

Le pipeline refuse maintenant de réutiliser un Bronze si un de ces éléments change :

- SQL ;
- config YAML de la métrique ;
- RAW SHA-256 ;
- manifest RAW ;
- fenêtre temporelle ;
- granularité ;
- publication lag ;
- tolerance ;
- output metrics ;
- version de schéma/cache.

## Fichiers modifiés

- `src/meta_data_factory/sources/dune/bronze.py`
- `tests/test_sprint84E_dune_bronze_strict_cache.py`

## Validation

Commande exécutée :

```bash
pytest -q \
  tests/test_sprint59_dune_fetch_skeleton.py \
  tests/test_sprint59_2_dune_bronze.py \
  tests/test_sprint59_3_dune_silver.py \
  tests/test_sprint60_dune_cost_optimization.py \
  tests/test_sprint61_dune_credit_guard.py \
  tests/test_sprint62_full_multisource_dune_orchestrator.py \
  tests/test_sprint84D_dune_unified_config.py \
  tests/test_sprint84E_dune_bronze_strict_cache.py
```

Résultat :

```text
27 passed
```

## Impact opérationnel

Le cache Bronze Dune devient sûr pour une architecture incrémentale future. Ce Sprint prépare directement :

- Sprint84F — moteur incrémental append-only ;
- Sprint84G — séparation Slow Macro Layer / Shock Layer ;
- Sprint84H — optimisation coûts/crédits Dune.
