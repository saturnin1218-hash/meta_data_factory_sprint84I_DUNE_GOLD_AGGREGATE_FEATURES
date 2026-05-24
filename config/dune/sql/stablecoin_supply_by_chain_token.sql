SELECT
  CAST(day AS TIMESTAMP) AS timestamp,
  'stablecoin_supply_by_chain_token' AS metric_name,
  upper(token_symbol) AS asset,
  lower(blockchain) AS chain,
  SUM(balance_usd) AS value,
  'usd' AS unit,
  '{{output_granularity}}' AS granularity
FROM stablecoins_multichain.balances
WHERE day >= DATE '{{start_date}}'
  AND day <  DATE '{{end_date}}'
  AND balance > 0
  AND balance_usd IS NOT NULL
GROUP BY 1,2,3,4,6,7
