# Sprint 74B — OKX Raw/Bronze

Ajouts :

- Source isolée `meta_data_factory.sources.okx`.
- Commandes CLI :
  - `okx-fetch`
  - `okx-raw-to-bronze`
  - `okx-e2e`
- Datasets OKX V1 :
  - `open_interest_history`
  - `open_interest_volume`
  - `long_short_account_ratio`
  - `funding_rate_history`
  - `mark_price_history`
  - `index_price_history`
  - `spot_taker_volume`
- Normalisation Bronze :
  - `okx_source_timestamp`
  - `okx_available_at`
  - `okx_fetched_at`
  - `okx_dataset`
  - `okx_key_type`
  - `okx_key_value`
  - `okx_mode`
- Manifest Bronze avec gap report, calls, PIT note et gouvernance des paramètres.

Notes :

- Aucune intégration Silver n'est ajoutée dans ce sprint.
- Les endpoints Rubik intraday fonctionnent surtout en rolling/latest window. Le manifest conserve explicitement le mode `latest` ou `range`.
- `spot_taker_volume` est volontairement typé SPOT seulement ; ne pas l'interpréter comme taker flow dérivés.
