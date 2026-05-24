# Sprint 84F — Dune Incremental Orchestrator + Append-only

## Objectif
Stabiliser Dune en mode data-platform institutionnelle avec une commande unique RAW → Bronze → Silver, sans recompute inutile, avec planification incrémentale, journal d'ingestion, watermark et verrouillage de run.

## Ajouts principaux

- Nouvelle commande CLI : `dune-incremental-e2e`.
- Nouveau module : `meta_data_factory.sources.dune.incremental`.
- Planificateur mensuel incrémental : détecte RAW/Bronze/Silver manquants.
- Mode `--dry-run-plan` pour connaître les fenêtres réellement à traiter sans consommer de crédit Dune.
- Watermark JSON : `manifests/dune_incremental/watermarks.json`.
- Journal append-only JSONL : `manifests/dune_incremental/journal.jsonl`.
- Lock de run : `manifests/locks/dune/incremental_<run_id>.lock`.
- Bronze append-only : si une partition Bronze existe, concatène les nouvelles lignes et déduplique par clé canonique.
- Réutilisation stricte du cache 84E conservée.

## Commande type

```powershell
python run.py dune-incremental-e2e `
  --metrics bridge_chain_netflow stablecoin_velocity defi_lending_global_stress `
  --start 2024-01-01 `
  --end 2024-04-01 `
  --granularity 1d `
  --symbol BTCUSDT `
  --interval 1h `
  --raw-root data_raw `
  --bronze-root data_bronze `
  --silver-root data_silver `
  --output-root data_silver_dune `
  --reuse-raw `
  --reuse-bronze `
  --reuse-silver
```

## Dry-run recommandé avant exécution réelle

```powershell
python run.py dune-incremental-e2e `
  --metrics bridge_chain_netflow stablecoin_velocity defi_lending_global_stress `
  --start 2024-01-01 `
  --end 2024-04-01 `
  --granularity 1d `
  --dry-run-plan
```

## Tests validés

- `tests/test_sprint59_dune_fetch_skeleton.py`
- `tests/test_sprint59_2_dune_bronze.py`
- `tests/test_sprint59_3_dune_silver.py`
- `tests/test_sprint60_dune_cost_optimization.py`
- `tests/test_sprint61_dune_credit_guard.py`
- `tests/test_sprint84D_dune_unified_config.py`
- `tests/test_sprint84E_dune_bronze_strict_cache.py`
- `tests/test_sprint84F_dune_incremental_orchestrator.py`

Résultat local : 24 passed, 1 skipped si pyarrow indisponible dans l'environnement de test.
