WITH ranked AS (
  SELECT
    date_trunc('{{granularity}}', deposit_block_time) AS timestamp,
    lower(withdrawal_chain) AS destination_chain,
    SUM(amount_usd) AS bridge_inflow_usd,
    ROW_NUMBER() OVER (
      PARTITION BY date_trunc('{{granularity}}', deposit_block_time)
      ORDER BY SUM(amount_usd) DESC
    ) AS rn
  FROM bridges_evms.flows
  WHERE deposit_block_time >= TIMESTAMP '{{start_date}}'
    AND deposit_block_time <  TIMESTAMP '{{end_date}}'
    AND amount_usd IS NOT NULL
  GROUP BY 1,2
)
SELECT
  timestamp,
  'dominant_destination_chain' AS metric_name,
  destination_chain AS asset,
  destination_chain AS chain,
  bridge_inflow_usd AS value,
  'usd' AS unit,
  '{{output_granularity}}' AS granularity
FROM ranked
WHERE rn = 1
