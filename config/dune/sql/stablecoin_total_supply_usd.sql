-- Sprint84A.2 Bloc B Stablecoin Liquidity — total stablecoin supply by chain.
-- Source table validated on Dune: stablecoins_multichain.balances.
-- Canonical output schema: timestamp, metric_name, chain, asset, value, unit, granularity.

SELECT
    CAST(day AS TIMESTAMP) AS timestamp,
    'stablecoin_total_supply_usd' AS metric_name,
    lower(blockchain) AS chain,
    'STABLECOINS' AS asset,
    sum(cast(balance_usd AS double)) AS value,
    'USD' AS unit,
    '{{output_granularity}}' AS granularity
FROM stablecoins_multichain.balances
WHERE day >= DATE '{{start_date}}'
  AND day < DATE '{{end_date}}'
  AND lower(blockchain) IN ('ethereum','tron','solana','base','arbitrum','bnb')
  AND upper(token_symbol) IN ('USDT','USDC','FDUSD','PYUSD','DAI','USDE')
  AND balance > 0
  AND balance_usd IS NOT NULL
GROUP BY 1, 3
ORDER BY 1, 3;
