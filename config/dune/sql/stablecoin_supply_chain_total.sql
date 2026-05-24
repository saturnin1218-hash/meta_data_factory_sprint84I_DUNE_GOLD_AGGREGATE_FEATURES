WITH supply AS (
  SELECT
    day,
    lower(blockchain) AS chain,
    SUM(balance_usd) AS stablecoin_total_supply_usd
  FROM stablecoins_multichain.balances
  WHERE day >= DATE '{{start_date}}'
    AND day <  DATE '{{end_date}}'
    AND balance > 0
    AND balance_usd IS NOT NULL
  GROUP BY 1,2
)
SELECT
  CAST(day AS TIMESTAMP) AS timestamp,
  'stablecoin_supply_chain_total' AS metric_name,
  'ALL' AS asset,
  chain,
  stablecoin_total_supply_usd AS value,
  'usd' AS unit,
  '{{output_granularity}}' AS granularity
FROM supply
