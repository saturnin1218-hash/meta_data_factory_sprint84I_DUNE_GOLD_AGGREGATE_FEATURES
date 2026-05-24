WITH events AS (
  SELECT date_trunc('{{granularity}}', evt_block_time) AS timestamp, 'borrow' AS event_type, COUNT(*) AS event_count
  FROM aave_v2_ethereum.LendingPool_evt_Borrow
  WHERE evt_block_time >= TIMESTAMP '{{start_date}}' AND evt_block_time < TIMESTAMP '{{end_date}}'
  GROUP BY 1,2
  UNION ALL
  SELECT date_trunc('{{granularity}}', evt_block_time) AS timestamp, 'repay' AS event_type, COUNT(*) AS event_count
  FROM aave_v2_ethereum.LendingPool_evt_Repay
  WHERE evt_block_time >= TIMESTAMP '{{start_date}}' AND evt_block_time < TIMESTAMP '{{end_date}}'
  GROUP BY 1,2
  UNION ALL
  SELECT date_trunc('{{granularity}}', evt_block_time) AS timestamp, 'liquidation' AS event_type, COUNT(*) AS event_count
  FROM aave_v2_ethereum.LendingPool_evt_LiquidationCall
  WHERE evt_block_time >= TIMESTAMP '{{start_date}}' AND evt_block_time < TIMESTAMP '{{end_date}}'
  GROUP BY 1,2
),
pivoted AS (
  SELECT
    timestamp,
    SUM(CASE WHEN event_type = 'borrow' THEN event_count ELSE 0 END) AS borrow_count,
    SUM(CASE WHEN event_type = 'repay' THEN event_count ELSE 0 END) AS repay_count,
    SUM(CASE WHEN event_type = 'liquidation' THEN event_count ELSE 0 END) AS liquidation_count
  FROM events
  GROUP BY 1
)
SELECT
  timestamp,
  'defi_lending_global_stress' AS metric_name,
  'defi_leverage_stress_score_proxy' AS asset,
  'ALL_PROTOCOLS' AS chain,
  liquidation_count + 0.5 * GREATEST(borrow_count - repay_count, 0) AS value,
  'score' AS unit,
  '{{output_granularity}}' AS granularity
FROM pivoted
