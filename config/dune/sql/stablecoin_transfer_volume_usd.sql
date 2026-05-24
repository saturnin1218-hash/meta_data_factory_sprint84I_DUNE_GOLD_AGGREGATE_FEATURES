-- Sprint84A.2 Bloc B Stablecoin Liquidity — transfer volume by chain/token.
-- Source table validated on Dune: stablecoins_multichain.transfers.
-- Canonical output schema: timestamp, metric_name, chain, asset, value, unit, granularity.

SELECT
    date_trunc('{{granularity}}', block_time) AS timestamp,
    'stablecoin_transfer_volume_usd' AS metric_name,
    lower(blockchain) AS chain,
    upper(token_symbol) AS asset,
    sum(cast(amount_usd AS double)) AS value,
    'USD' AS unit,
    '{{output_granularity}}' AS granularity
FROM stablecoins_multichain.transfers
WHERE block_date >= DATE '{{start_date}}'
  AND block_date < DATE '{{end_date}}'
  AND lower(blockchain) IN ('ethereum','tron','solana','base','arbitrum','bnb')
  AND upper(token_symbol) IN ('USDT','USDC','FDUSD','PYUSD','DAI','USDE')
  AND amount_usd IS NOT NULL
GROUP BY 1, 3, 4
ORDER BY 1, 3, 4;
