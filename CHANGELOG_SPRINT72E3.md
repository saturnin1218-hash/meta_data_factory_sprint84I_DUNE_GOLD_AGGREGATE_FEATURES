# Sprint 72E.3 — Real DIA Historical Bronze Parser

Fixes the DIA historical ChartPoints Bronze integration.

## Changes

- Bronze schema is now `dia_top_venues_bronze_v72e3`.
- `dia-top-venues-fetch --start --end` writes the requested historical window in the raw folder name as `start_end`.
- `dia-top-venues-to-bronze` now parses DIA `chartPoints` payloads using the documented `DataPoints -> Series -> columns/values` shape.
- Historical DIA points are kept as rows with:
  - `filter` / `dia_filter`
  - `value`
  - `dia_symbol`
  - `dia_exchange`
  - `source_timestamp`
  - `available_at`
  - `requested_start`, `requested_end`, `in_requested_window`
- DIA ChartPoints are not silently dropped if the endpoint returns a wider history than the requested window.
- Multiple filters sharing the same timestamp are no longer deduplicated into one row.

## Validation

Targeted tests:

```text
8 passed
```

Full local test pass in this environment is blocked only by missing parquet engines (`pyarrow`/`fastparquet`) for unrelated legacy tests.
