-- Sprint84A.2 Bloc B Stablecoin Liquidity — daily supply growth rate by chain.
-- Source table validated on Dune: stablecoins_multichain.balances.
-- Canonical output schema: timestamp, metric_name, chain, asset, value, unit, granularity.

WITH supply AS (
    SELECT
        day,
        lower(blockchain) AS chain,
        sum(cast(balance_usd AS double)) AS stablecoin_total_supply_usd
    FROM stablecoins_multichain.balances
    WHERE day >= DATE '{{start_date}}' - INTERVAL '1' day
      AND day < DATE '{{end_date}}'
      AND lower(blockchain) IN ('ethereum','tron','solana','base','arbitrum','bnb')
      AND upper(token_symbol) IN ('USDT','USDC','FDUSD','PYUSD','DAI','USDE')
      AND balance > 0
      AND balance_usd IS NOT NULL
    GROUP BY 1, 2
), growth AS (
    SELECT
        day,
        chain,
        CASE
            WHEN lag(stablecoin_total_supply_usd) OVER (PARTITION BY chain ORDER BY day) > 0
            THEN stablecoin_total_supply_usd / lag(stablecoin_total_supply_usd) OVER (PARTITION BY chain ORDER BY day) - 1
        END AS growth_rate
    FROM supply
)
SELECT
    CAST(day AS TIMESTAMP) AS timestamp,
    'stablecoin_growth_rate_1d' AS metric_name,
    chain,
    'STABLECOINS' AS asset,
    growth_rate AS value,
    'ratio' AS unit,
    '{{output_granularity}}' AS granularity
FROM growth
WHERE day >= DATE '{{start_date}}'
  AND day < DATE '{{end_date}}'
  AND growth_rate IS NOT NULL
ORDER BY 1, 3;
