# Sprint 77B — Deribit History Control Modes

## Objectif

Rendre le comportement Deribit options historique explicite et contrôlable dans `global-cross-exchange-e2e` et `institutional-full-e2e`.

## Nouveau flag

```powershell
--deribit-history-mode required|optional|off
```

## Modes

- `required` : comportement institutionnel strict. Deribit historique est obligatoire ; une erreur bloque le pipeline.
- `optional` : Deribit historique est tenté ; en cas d'erreur, le pipeline continue en mode degraded avec fallback vers le Silver Dune/yfinance.
- `off` : Deribit historique est désactivé ; le pipeline utilise le Silver Dune/yfinance comme base institutionnelle.

## Modifications techniques

- Ajout du flag dans les parsers CLI `global-cross-exchange-e2e` et `institutional-full-e2e`.
- Mapping rétrocompatible vers `require_deribit_history` pour les fonctions existantes.
- Fallback automatique vers `dune_output_root` lorsque Deribit est `optional` ou `off`.
- Payloads/manifests enrichis avec :
  - `deribit_history_mode`
  - `deribit_history.status`
  - `deribit_history.required`
  - `effective_final_silver_root`
  - `institutional_effective_root`
- Conservation du comportement strict par défaut : `required`.

## Commande de vérification CLI

```powershell
python run.py global-cross-exchange-e2e --help
python run.py institutional-full-e2e --help
```

Les deux commandes doivent afficher `--deribit-history-mode {required,optional,off}`.
