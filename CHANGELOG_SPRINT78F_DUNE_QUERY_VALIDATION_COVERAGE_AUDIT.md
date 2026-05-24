# Sprint 78F — Dune Query Validation & Coverage Audit

## Objectif
Ne plus considérer une métrique Dune comme exploitable simplement parce que le fetch/bronze n'a pas crashé.
Une métrique peut être techniquement matérialisée mais inutilisable si elle retourne 0 ligne sur toute la période.

## Ajouts CLI

```powershell
--dune-empty-metric-policy warn|degraded|error
--dune-allow-empty-metrics <metric...>
```

## Nouveaux statuts par métrique

- `ok` : au moins une ligne sur la période demandée
- `empty_valid` : 0 ligne, mais explicitement autorisée par `--dune-allow-empty-metrics`
- `empty_suspect` : 0 ligne, non autorisée, à auditer avant feature engineering
- `failed` : échec fetch/bronze réel

## Manifest / résultat enrichi

Le bloc `dune_stage` contient maintenant :

- `coverage_audit`
- `successful_metrics`
- `merge_metrics`
- `empty_valid_metrics`
- `empty_suspect_metrics`
- `failed_metrics`
- `empty_metric_policy`

## Comportement

Par défaut :

```powershell
--dune-empty-metric-policy degraded
```

Donc une métrique vide suspecte :

- ne casse pas le pipeline global ;
- n'est pas mergée comme métrique exploitable ;
- est signalée clairement dans le manifest ;
- Deribit continue.

Pour rendre le contrôle bloquant :

```powershell
--dune-empty-metric-policy error
```

Pour accepter explicitement une métrique sparse :

```powershell
--dune-allow-empty-metrics btc_cex_netflow
```

