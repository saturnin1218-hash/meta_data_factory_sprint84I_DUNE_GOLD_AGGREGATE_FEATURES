-- Sprint 79 — BTC CEX netflow SQL repaired + schema-drift hardened.
-- Semantics: CEX-labelled BTC inflow minus CEX-labelled BTC outflow, aggregated by bucket.
-- Required canonical output schema:
--   timestamp, metric_name, chain, asset, value, unit, granularity
-- Notes:
--   * Avoids reserved/ambiguous column name `timestamp` inside CTEs.
--   * Avoids `cal.timestamp`, which failed on Dune with: Column 'cal.timestamp' cannot be resolved.
--   * Uses `bucket_ts` internally, then aliases to `timestamp` only in the final SELECT.

WITH cex_addresses AS (
    SELECT DISTINCT
        lower(cast(address AS varchar)) AS address,
        cex_name
    FROM cex.addresses
    WHERE lower(blockchain) = 'bitcoin'
      AND address IS NOT NULL
),
inflows AS (
    SELECT
        date_trunc('{{granularity}}', o.block_time) AS bucket_ts,
        sum(cast(o.value AS double)) AS inflow_btc
    FROM bitcoin.outputs o
    JOIN cex_addresses c
      ON lower(cast(o.address AS varchar)) = c.address
    WHERE o.block_time >= TIMESTAMP '{{start_date}}'
      AND o.block_time < TIMESTAMP '{{end_date}}'
      AND o.address IS NOT NULL
    GROUP BY 1
),
outflows AS (
    SELECT
        date_trunc('{{granularity}}', i.block_time) AS bucket_ts,
        sum(cast(i.value AS double)) AS outflow_btc
    FROM bitcoin.inputs i
    JOIN cex_addresses c
      ON lower(cast(i.address AS varchar)) = c.address
    WHERE i.block_time >= TIMESTAMP '{{start_date}}'
      AND i.block_time < TIMESTAMP '{{end_date}}'
      AND i.address IS NOT NULL
      AND coalesce(i.is_coinbase, false) = false
    GROUP BY 1
),
calendar AS (
    SELECT bucket_ts FROM inflows
    UNION
    SELECT bucket_ts FROM outflows
)
SELECT
    c.bucket_ts AS timestamp,
    'btc_cex_netflow' AS metric_name,
    'bitcoin' AS chain,
    'BTC' AS asset,
    coalesce(i.inflow_btc, 0) - coalesce(o.outflow_btc, 0) AS value,
    'BTC' AS unit,
    '{{output_granularity}}' AS granularity
FROM calendar c
LEFT JOIN inflows i ON c.bucket_ts = i.bucket_ts
LEFT JOIN outflows o ON c.bucket_ts = o.bucket_ts
WHERE coalesce(i.inflow_btc, 0) <> 0
   OR coalesce(o.outflow_btc, 0) <> 0
ORDER BY 1;
