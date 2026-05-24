# Sprint 84G — True Window Incremental Append-Only

## Objectif
Transformer le moteur Dune incrémental de "partition-centric" en vrai append-only par sous-fenêtres.

## Corrections principales

- Ajout d'un cache Bronze par `window_fingerprint`.
- `start/end` ne rendent plus invalide toute la partition mensuelle lors d'un append.
- Ajout de `bronze_window_fingerprints` dans les manifests Bronze.
- Ajout de `bronze_covered_windows` pour auditer les fenêtres déjà écrites.
- Ajout d'un contrat de partition séparé du contrat de fenêtre.
- Append RAW compatible fenêtres partielles.
- `raw_window_coverage` dans les manifests RAW.
- Déduplication des lignes RAW et Bronze.
- L'orchestrateur `dune-incremental-e2e` appelle maintenant le fetch Dune en mode append-only.

## Comportement cible validé

Run 1 :

```powershell
python run.py dune-incremental-e2e `
  --metrics bridge_chain_netflow `
  --start 2024-01-01 `
  --end 2024-01-04 `
  --granularity 4h
```

Run 2 :

```powershell
python run.py dune-incremental-e2e `
  --metrics bridge_chain_netflow `
  --start 2024-01-04 `
  --end 2024-01-06 `
  --granularity 4h
```

Résultat attendu : append de la nouvelle fenêtre, sans invalider la partition `2024-01`.

## Tests

Commande validée :

```bash
pytest -q \
  tests/test_sprint59_dune_fetch_skeleton.py \
  tests/test_sprint59_2_dune_bronze.py \
  tests/test_sprint59_3_dune_silver.py \
  tests/test_sprint60_dune_cost_optimization.py \
  tests/test_sprint61_dune_credit_guard.py \
  tests/test_sprint62_full_multisource_dune_orchestrator.py \
  tests/test_sprint84D_dune_unified_config.py \
  tests/test_sprint84E_dune_bronze_strict_cache.py \
  tests/test_sprint84F_dune_incremental_orchestrator.py \
  tests/test_sprint84f1_dune_4h_granularity.py \
  tests/test_sprint84G_true_window_append_only.py
```

Résultat : `30 passed, 2 skipped`.
