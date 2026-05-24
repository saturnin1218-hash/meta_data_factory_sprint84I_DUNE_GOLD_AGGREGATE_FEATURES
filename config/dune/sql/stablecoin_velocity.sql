WITH transfer_volume AS (
  SELECT
    date_trunc('{{granularity}}', block_time) AS timestamp,
    lower(blockchain) AS chain,
    upper(token_symbol) AS asset,
    SUM(amount_usd) AS stablecoin_transfer_volume_usd
  FROM stablecoins_multichain.transfers
  WHERE block_date >= DATE '{{start_date}}'
    AND block_date <  DATE '{{end_date}}'
    AND amount_usd IS NOT NULL
  GROUP BY 1,2,3
),
daily_supply AS (
  SELECT
    day,
    lower(blockchain) AS chain,
    upper(token_symbol) AS asset,
    SUM(balance_usd) AS stablecoin_supply_usd
  FROM stablecoins_multichain.balances
  WHERE day >= DATE '{{start_date}}'
    AND day <  DATE '{{end_date}}'
    AND balance > 0
    AND balance_usd IS NOT NULL
  GROUP BY 1,2,3
)
SELECT
  t.timestamp,
  'stablecoin_velocity' AS metric_name,
  t.asset,
  t.chain,
  t.stablecoin_transfer_volume_usd / NULLIF(s.stablecoin_supply_usd, 0) AS value,
  'ratio' AS unit,
  '{{output_granularity}}' AS granularity
FROM transfer_volume t
LEFT JOIN daily_supply s
  ON DATE(t.timestamp) = s.day
 AND t.chain = s.chain
 AND t.asset = s.asset
WHERE s.stablecoin_supply_usd IS NOT NULL
