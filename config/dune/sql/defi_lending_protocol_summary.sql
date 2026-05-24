WITH events AS (
  SELECT date_trunc('{{granularity}}', evt_block_time) AS timestamp, 'aave_v2_ethereum' AS chain, 'borrow' AS event_type, COUNT(*) AS event_count
  FROM aave_v2_ethereum.LendingPool_evt_Borrow
  WHERE evt_block_time >= TIMESTAMP '{{start_date}}' AND evt_block_time < TIMESTAMP '{{end_date}}'
  GROUP BY 1,2,3
  UNION ALL
  SELECT date_trunc('{{granularity}}', evt_block_time) AS timestamp, 'aave_v2_ethereum' AS chain, 'repay' AS event_type, COUNT(*) AS event_count
  FROM aave_v2_ethereum.LendingPool_evt_Repay
  WHERE evt_block_time >= TIMESTAMP '{{start_date}}' AND evt_block_time < TIMESTAMP '{{end_date}}'
  GROUP BY 1,2,3
  UNION ALL
  SELECT date_trunc('{{granularity}}', evt_block_time) AS timestamp, 'aave_v2_ethereum' AS chain, 'liquidation' AS event_type, COUNT(*) AS event_count
  FROM aave_v2_ethereum.LendingPool_evt_LiquidationCall
  WHERE evt_block_time >= TIMESTAMP '{{start_date}}' AND evt_block_time < TIMESTAMP '{{end_date}}'
  GROUP BY 1,2,3
),
pivoted AS (
  SELECT
    timestamp,
    chain,
    SUM(CASE WHEN event_type = 'borrow' THEN event_count ELSE 0 END)
      - SUM(CASE WHEN event_type = 'repay' THEN event_count ELSE 0 END)
        AS net_borrow_event_pressure
  FROM events
  GROUP BY 1,2
)
SELECT
  timestamp,
  'defi_lending_protocol_summary' AS metric_name,
  'net_borrow_event_pressure' AS asset,
  chain,
  net_borrow_event_pressure AS value,
  'count' AS unit,
  '{{output_granularity}}' AS granularity
FROM pivoted
