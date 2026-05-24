# Sprint 73A — Bybit Institutional Flow Core

## Added

- New `meta_data_factory.sources.bybit` module.
- New Bybit V5 datasets:
  - `open_interest_history` via `/v5/market/open-interest`
  - `funding_history` via `/v5/market/funding/history`
  - `premium_index_kline` via `/v5/market/premium-index-price-kline`
  - `mark_price_kline` via `/v5/market/mark-price-kline`
- New CLI commands:
  - `bybit-fetch`
  - `bybit-raw-to-bronze`
  - `bybit-e2e`
  - `bybit-silver-merge`
- Bronze manifests with PIT semantics and `negative_age_count` QA.
- Feature registry group `bybit_institutional_flow`.

## Design

This sprint intentionally excludes DIA from governed Gold/model features and introduces Bybit as the first semantically reliable cross-exchange institutional flow layer.

## Default MVP

```text
open_interest_history + funding_history + premium_index_kline + mark_price_kline
```

## PIT contract

- Raw stores exact Bybit API payloads.
- Bronze normalizes timestamps to UTC.
- Silver merge uses backward-only `merge_asof` with `bybit_available_at <= base timestamp`.
