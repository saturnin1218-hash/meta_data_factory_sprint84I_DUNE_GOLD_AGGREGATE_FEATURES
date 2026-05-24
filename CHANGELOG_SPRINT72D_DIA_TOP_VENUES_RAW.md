# Sprint 72D — DIA + Top Venues Raw Data Lake

- Added `dia-top-venues-fetch` command.
- Added `dia-top-venues-to-bronze` command.
- Added Raw JSON envelopes for DIA and top venue snapshots.
- Added Bronze minimal common schema.
- Added URL builders for DIA, Binance, Bybit, OKX and Coinbase.
- Added raw-only QA policy: no feature engineering in this layer.
- Added targeted tests for URL builders, raw normalization and Bronze manifest.
