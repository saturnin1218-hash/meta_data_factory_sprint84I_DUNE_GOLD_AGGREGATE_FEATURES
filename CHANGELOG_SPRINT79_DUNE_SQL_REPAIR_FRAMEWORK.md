# Sprint 79 — Dune SQL Repair Framework

Objectif: ne plus masquer les problèmes Dune, mais les réparer et les diagnostiquer avant exécution massive.

Ajouts principaux:
- `dune-sql-validate` : commande CLI de validation locale/live des SQL Dune.
- `--dune-sql-preflight off|local|live` dans `global-cross-exchange-e2e` et `institutional-full-e2e`.
- rendu SQL debug dans `manifests/dune_sql_debug/rendered_sql`.
- manifeste `.failed.manifest.json` et `.failed.sql` si une exécution SQL Dune échoue.
- validation des colonnes retournées par Dune dans les manifests RAW.
- correction réelle de `btc_cex_netflow.sql`: suppression de `cal.timestamp`, usage interne de `bucket_ts`.

Commande de diagnostic recommandée avant run global:

```powershell
python run.py dune-sql-validate `
  --metrics btc_cex_netflow stablecoin_net_issuance eth_cex_netflow `
  --start 2023-01-01 `
  --end 2023-03-01 `
  --granularity 1d
```

Validation live courte:

```powershell
python run.py dune-sql-validate `
  --metrics btc_cex_netflow `
  --start 2023-01-01 `
  --end 2023-03-01 `
  --granularity 1d `
  --live
```
