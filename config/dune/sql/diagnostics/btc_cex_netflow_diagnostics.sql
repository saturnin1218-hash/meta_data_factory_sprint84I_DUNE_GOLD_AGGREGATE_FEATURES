-- Sprint 78G diagnostic query for BTC CEX netflow.
-- Purpose: quickly identify if a zero-row result comes from missing CEX labels,
-- missing Bitcoin table coverage, or genuinely no flows in the requested window.

WITH cex_addresses AS (
    SELECT DISTINCT lower(cast(address AS varchar)) AS address, cex_name
    FROM cex.addresses
    WHERE lower(blockchain) = 'bitcoin'
      AND address IS NOT NULL
),
label_stats AS (
    SELECT count(*) AS bitcoin_cex_address_count
    FROM cex_addresses
),
output_matches AS (
    SELECT count(*) AS output_match_rows, coalesce(sum(o.value), 0) AS output_match_btc
    FROM bitcoin.outputs o
    JOIN cex_addresses c ON lower(o.address) = c.address
    WHERE o.block_time >= TIMESTAMP '{{start_date}}'
      AND o.block_time < TIMESTAMP '{{end_date}}'
),
input_matches AS (
    SELECT count(*) AS input_match_rows, coalesce(sum(i.value), 0) AS input_match_btc
    FROM bitcoin.inputs i
    JOIN cex_addresses c ON lower(i.address) = c.address
    WHERE i.block_time >= TIMESTAMP '{{start_date}}'
      AND i.block_time < TIMESTAMP '{{end_date}}'
      AND coalesce(i.is_coinbase, false) = false
)
SELECT
    '{{start_date}}' AS start_date,
    '{{end_date}}' AS end_date,
    l.bitcoin_cex_address_count,
    o.output_match_rows,
    o.output_match_btc,
    i.input_match_rows,
    i.input_match_btc,
    CASE
        WHEN l.bitcoin_cex_address_count = 0 THEN 'NO_BITCOIN_CEX_LABELS'
        WHEN o.output_match_rows = 0 AND i.input_match_rows = 0 THEN 'LABELS_EXIST_BUT_NO_MATCHED_BTC_FLOWS'
        ELSE 'BTC_CEX_FLOW_DATA_AVAILABLE'
    END AS diagnostic_status
FROM label_stats l
CROSS JOIN output_matches o
CROSS JOIN input_matches i;
