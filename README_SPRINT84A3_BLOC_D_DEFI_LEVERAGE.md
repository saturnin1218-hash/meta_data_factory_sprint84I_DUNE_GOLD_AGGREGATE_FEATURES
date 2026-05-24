# Sprint 84A.3 — Bloc D DeFi Leverage Integration

Ce patch ajoute le Bloc D DeFi Leverage au framework Dune existant déjà enrichi avec :

- Bloc A — Bridge Flows
- Bloc B — Stablecoin Liquidity

## Objectif

Intégrer des métriques Dune DeFi leverage en production candidate, au format canonique Dune déjà utilisé par le pipeline :

```text
timestamp, metric_name, chain, asset, value, unit, granularity
```

## Métriques ajoutées

- `defi_borrow_event_count`
- `defi_repay_event_count`
- `defi_supply_event_count`
- `defi_liquidation_event_count`
- `defi_net_borrow_event_pressure`
- `defi_leverage_stress_score_proxy`

## Sources Dune validées

- `aave_v2_ethereum.LendingPool_evt_Deposit`
- `aave_v2_ethereum.LendingPool_evt_Borrow`
- `aave_v2_ethereum.LendingPool_evt_Repay`
- `aave_v2_ethereum.LendingPool_evt_LiquidationCall`
- `compound_v2_ethereum.cErc20_evt_Borrow`
- `compound_v2_ethereum.cErc20_evt_RepayBorrow`
- `compound_v2_ethereum.cErc20_evt_LiquidateBorrow`
- `morpho_blue_ethereum.MorphoBlue_evt_Supply`
- `morpho_blue_ethereum.MorphoBlue_evt_Borrow`
- `morpho_blue_ethereum.MorphoBlue_evt_Repay`
- `morpho_blue_ethereum.MorphoBlue_evt_Liquidate`
- `spark_protocol_ethereum.Pool_evt_Supply`
- `spark_protocol_ethereum.Pool_evt_Borrow`
- `spark_protocol_ethereum.Pool_evt_Repay`
- `spark_protocol_ethereum.Pool_evt_LiquidationCall`

## Fichiers modifiés / ajoutés

- `config/dune/dune_metrics.yml`
- `config/dune/sql/defi_borrow_event_count.sql`
- `config/dune/sql/defi_repay_event_count.sql`
- `config/dune/sql/defi_supply_event_count.sql`
- `config/dune/sql/defi_liquidation_event_count.sql`
- `config/dune/sql/defi_net_borrow_event_pressure.sql`
- `config/dune/sql/defi_leverage_stress_score_proxy.sql`
- `config/feature_governance/feature_registry.yml`
- `config/feature_governance/raw_data_catalog.yml`
- `src/meta_data_factory/sources/dune/schemas.py`

## Limitation volontaire

Les métriques Sprint 84A.3 sont des métriques de counts/stress proxy. Les montants bruts ne sont pas normalisés en décimales ni en USD.

La normalisation token decimals / prix / filtrage stablecoin-only borrow doit rester dans un sprint ultérieur pour éviter d’introduire une fausse précision institutionnelle.

## Exemple de test ciblé

```powershell
python run.py dune-sql-validate `
  --metrics defi_borrow_event_count defi_repay_event_count defi_liquidation_event_count defi_leverage_stress_score_proxy `
  --start 2023-01-01 `
  --end 2023-01-08 `
  --granularity 1d
```

Puis, si validation OK, pipeline classique : raw -> bronze -> silver selon les commandes Dune déjà présentes dans le framework.
