# Sprint 74B.1 — OKX OI Daily Governance Hotfix

## Objectif

Stabiliser OKX avant passage Silver en privilégiant l'Open Interest OKX journalier backfillable (`period=1D`) plutôt que l'OI intraday Rubik rolling.

## Changements

- Ajout du dataset `open_interest_history_daily`.
- Alias acceptés : `oi_daily`, `open_interest_daily`, `open_interest_history_1d`.
- `open_interest_history_daily` force automatiquement `period=1D` et `mode=range`.
- Manifests enrichis avec :
  - `history_mode`
  - `retention_semantics`
  - `supports_true_range`
  - `supports_true_pagination`
  - `safe_for_backfill`
  - `safe_for_silver_historical`
  - `available_at_policy`
  - `revision_risk`
  - `data_quality_tier`
- Pour les datasets Rubik rolling (`open_interest_volume`, `long_short_account_ratio`, `spot_taker_volume`), `okx_available_at = okx_fetched_at` en Bronze.
- Funding OKX basculé vers une tentative de pagination cursor `before` au lieu de `begin/end`.
- Defaults `okx-e2e` recentrés sur les datasets plus sûrs pour une V1 historique :
  - `open_interest_history_daily`
  - `funding_rate_history`
  - `mark_price_history`
  - `index_price_history`

## Gouvernance

- `open_interest_history_daily` peut être candidat Silver historique.
- `open_interest_history` intraday reste rolling/latest et doit rester hors Silver historique tant que l'archive locale append-only n'existe pas.
- Les ratios/taker Rubik restent Raw/Bronze ou live-capture, pas Gold/ML historique.
