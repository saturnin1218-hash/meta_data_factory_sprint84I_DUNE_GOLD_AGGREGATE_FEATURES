SELECT
  date_trunc('{{granularity}}', block_time) AS timestamp,
  'stablecoin_transfer_volume' AS metric_name,
  upper(token_symbol) AS asset,
  lower(blockchain) AS chain,
  SUM(amount_usd) AS value,
  'usd' AS unit,
  '{{output_granularity}}' AS granularity
FROM stablecoins_multichain.transfers
WHERE block_date >= DATE '{{start_date}}'
  AND block_date <  DATE '{{end_date}}'
  AND amount_usd IS NOT NULL
GROUP BY 1,2,3,4,6,7
