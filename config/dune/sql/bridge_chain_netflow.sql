WITH flows AS (
  SELECT
    date_trunc('{{granularity}}', deposit_block_time) AS timestamp,
    lower(deposit_chain) AS source_chain,
    lower(withdrawal_chain) AS destination_chain,
    SUM(amount_usd) AS amount_usd
  FROM bridges_evms.flows
  WHERE deposit_block_time >= TIMESTAMP '{{start_date}}'
    AND deposit_block_time <  TIMESTAMP '{{end_date}}'
    AND amount_usd IS NOT NULL
  GROUP BY 1,2,3
),
inflows AS (
  SELECT timestamp, destination_chain AS chain, SUM(amount_usd) AS bridge_inflow_usd
  FROM flows
  GROUP BY 1,2
),
outflows AS (
  SELECT timestamp, source_chain AS chain, SUM(amount_usd) AS bridge_outflow_usd
  FROM flows
  GROUP BY 1,2
),
merged AS (
  SELECT
    COALESCE(i.timestamp, o.timestamp) AS timestamp,
    COALESCE(i.chain, o.chain) AS chain,
    COALESCE(i.bridge_inflow_usd, 0) AS bridge_inflow_usd,
    COALESCE(o.bridge_outflow_usd, 0) AS bridge_outflow_usd
  FROM inflows i
  FULL OUTER JOIN outflows o
    ON i.timestamp = o.timestamp
   AND i.chain = o.chain
)
SELECT
  timestamp,
  'bridge_chain_netflow' AS metric_name,
  'net_bridge_flow_usd' AS asset,
  chain,
  bridge_inflow_usd - bridge_outflow_usd AS value,
  'usd' AS unit,
  '{{output_granularity}}' AS granularity
FROM merged
