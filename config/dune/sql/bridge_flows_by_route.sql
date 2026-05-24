SELECT
  date_trunc('{{granularity}}', deposit_block_time) AS timestamp,
  'bridge_flows_by_route' AS metric_name,
  COALESCE(bridge_name, 'unknown_bridge') AS asset,
  lower(deposit_chain) || '->' || lower(withdrawal_chain) AS chain,
  SUM(amount_usd) AS value,
  'usd' AS unit,
  '{{output_granularity}}' AS granularity
FROM bridges_evms.flows
WHERE deposit_block_time >= TIMESTAMP '{{start_date}}'
  AND deposit_block_time <  TIMESTAMP '{{end_date}}'
  AND amount_usd IS NOT NULL
GROUP BY 1,2,3,4,6,7
