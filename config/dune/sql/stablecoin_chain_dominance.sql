-- Sprint84A.2 Bloc B Stablecoin Liquidity — chain dominance within selected stablecoin universe.
-- Source table validated on Dune: stablecoins_multichain.balances.
-- Canonical output schema: timestamp, metric_name, chain, asset, value, unit, granularity.

WITH chain_supply AS (
    SELECT
        day,
        lower(blockchain) AS chain,
        sum(cast(balance_usd AS double)) AS stablecoin_total_supply_usd
    FROM stablecoins_multichain.balances
    WHERE day >= DATE '{{start_date}}'
      AND day < DATE '{{end_date}}'
      AND lower(blockchain) IN ('ethereum','tron','solana','base','arbitrum','bnb')
      AND upper(token_symbol) IN ('USDT','USDC','FDUSD','PYUSD','DAI','USDE')
      AND balance > 0
      AND balance_usd IS NOT NULL
    GROUP BY 1, 2
), global_supply AS (
    SELECT day, sum(stablecoin_total_supply_usd) AS global_supply_usd
    FROM chain_supply
    GROUP BY 1
)
SELECT
    CAST(c.day AS TIMESTAMP) AS timestamp,
    'stablecoin_chain_dominance' AS metric_name,
    c.chain,
    'STABLECOINS' AS asset,
    c.stablecoin_total_supply_usd / nullif(g.global_supply_usd, 0) AS value,
    'ratio' AS unit,
    '{{output_granularity}}' AS granularity
FROM chain_supply c
JOIN global_supply g ON c.day = g.day
ORDER BY 1, 3;
