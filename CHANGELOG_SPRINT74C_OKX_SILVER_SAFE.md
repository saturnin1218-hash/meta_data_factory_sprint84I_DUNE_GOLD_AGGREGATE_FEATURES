# Sprint 74C — OKX Silver Merge SAFE

Ajout de `okx-silver-merge` pour fusionner uniquement les datasets OKX historiquement sûrs dans une Silver existante :

- `open_interest_history_daily` (OI daily, range backfillable)
- `mark_price_history` (1h)
- `index_price_history` (1h)

Sont explicitement exclus du Silver historique SAFE : funding API limitée, OI intraday rolling, OI volume, long/short ratio et spot taker volume.

La fusion utilise exclusivement `merge_asof` backward-only avec QA `negative_age_count = 0`.
