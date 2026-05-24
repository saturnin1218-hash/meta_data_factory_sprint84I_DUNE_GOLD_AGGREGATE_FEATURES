# Sprint 84D — Dune Unified Config Governance

Objectif : conserver l'ancien bloc Dune validé historiquement et les nouveaux blocs Macro Core A/B/D sans créer de doublons économiques invisibles dans Gold/ML.

## Changements

- `config/dune/dune_metrics.yml` devient une configuration Dune unifiée.
- Les métriques legacy restent actives :
  - `dune_corepack_v1`
  - `btc_cex_netflow`
  - `eth_cex_netflow`
  - `stablecoin_net_issuance`
  - `cex_stablecoin_netflow`
  - `whale_to_cex_flow`
- Les blocs Macro Core Sprint84C restent actifs :
  - Bloc A Bridge Flows
  - Bloc B Stablecoin Liquidity
  - Bloc D DeFi Leverage
- Ajout de métadonnées de gouvernance par métrique :
  - `block`
  - `layer`
  - `domain`
  - `family`
  - `status`
  - `cost_tier`
  - `economic_identity`
  - `gold_eligible`
  - `ml_feature_allowed`
- Le loader Dune accepte maintenant `sql_file` et `sql_path`.
- `sql_file: xxx.sql` est résolu vers `config/dune/sql/xxx.sql`.
- `DuneMetricConfig.to_dict()` expose les champs de gouvernance.
- `DUNE_CORE_METRICS` inclut aussi les métriques Macro Core Sprint84C.

## Tests validés

Commande :

```powershell
PYTHONPATH=src pytest -q tests/test_sprint84D_dune_unified_config.py tests/test_sprint59_dune_fetch_skeleton.py tests/test_sprint59_2_dune_bronze.py tests/test_sprint59_3_dune_silver.py tests/test_sprint60_dune_cost_optimization.py tests/test_sprint61_dune_credit_guard.py tests/test_sprint62_full_multisource_dune_orchestrator.py
```

Résultat : `25 passed`.

## Décision de gouvernance

On garde les deux générations Dune, mais elles ne sont plus mélangées implicitement :

- legacy CEX/whale/stablecoin netflow = signaux de flux/shock ;
- Macro Core A/B/D = signaux on-chain macro/liquidité/leverage ;
- les doublons économiques sont évités via `domain`, `family` et `economic_identity`.

