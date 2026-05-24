-- Sprint84A.3 Bloc D DeFi Leverage — liquidation_event_count.
-- Production candidate based on event counts from validated lending protocol event tables.
-- Canonical output schema: timestamp, metric_name, chain, asset, value, unit, granularity.
-- asset = protocol, chain = ethereum. Amounts are not USD-normalized in Sprint84A.3.

WITH defi_events AS (
    SELECT date_trunc('{{granularity}}', evt_block_time) AS timestamp, 'aave_v2_ethereum' AS protocol, 'supply' AS event_type, COUNT(*) AS event_count
    FROM aave_v2_ethereum.LendingPool_evt_Deposit
    WHERE evt_block_time >= TIMESTAMP '{{start_date}}' AND evt_block_time < TIMESTAMP '{{end_date}}'
    GROUP BY 1,2,3
    UNION ALL
    SELECT date_trunc('{{granularity}}', evt_block_time) AS timestamp, 'aave_v2_ethereum' AS protocol, 'borrow' AS event_type, COUNT(*) AS event_count
    FROM aave_v2_ethereum.LendingPool_evt_Borrow
    WHERE evt_block_time >= TIMESTAMP '{{start_date}}' AND evt_block_time < TIMESTAMP '{{end_date}}'
    GROUP BY 1,2,3
    UNION ALL
    SELECT date_trunc('{{granularity}}', evt_block_time) AS timestamp, 'aave_v2_ethereum' AS protocol, 'repay' AS event_type, COUNT(*) AS event_count
    FROM aave_v2_ethereum.LendingPool_evt_Repay
    WHERE evt_block_time >= TIMESTAMP '{{start_date}}' AND evt_block_time < TIMESTAMP '{{end_date}}'
    GROUP BY 1,2,3
    UNION ALL
    SELECT date_trunc('{{granularity}}', evt_block_time) AS timestamp, 'aave_v2_ethereum' AS protocol, 'liquidation' AS event_type, COUNT(*) AS event_count
    FROM aave_v2_ethereum.LendingPool_evt_LiquidationCall
    WHERE evt_block_time >= TIMESTAMP '{{start_date}}' AND evt_block_time < TIMESTAMP '{{end_date}}'
    GROUP BY 1,2,3
    UNION ALL
    SELECT date_trunc('{{granularity}}', evt_block_time) AS timestamp, 'compound_v2_ethereum' AS protocol, 'borrow' AS event_type, COUNT(*) AS event_count
    FROM compound_v2_ethereum.cErc20_evt_Borrow
    WHERE evt_block_time >= TIMESTAMP '{{start_date}}' AND evt_block_time < TIMESTAMP '{{end_date}}'
    GROUP BY 1,2,3
    UNION ALL
    SELECT date_trunc('{{granularity}}', evt_block_time) AS timestamp, 'compound_v2_ethereum' AS protocol, 'repay' AS event_type, COUNT(*) AS event_count
    FROM compound_v2_ethereum.cErc20_evt_RepayBorrow
    WHERE evt_block_time >= TIMESTAMP '{{start_date}}' AND evt_block_time < TIMESTAMP '{{end_date}}'
    GROUP BY 1,2,3
    UNION ALL
    SELECT date_trunc('{{granularity}}', evt_block_time) AS timestamp, 'compound_v2_ethereum' AS protocol, 'liquidation' AS event_type, COUNT(*) AS event_count
    FROM compound_v2_ethereum.cErc20_evt_LiquidateBorrow
    WHERE evt_block_time >= TIMESTAMP '{{start_date}}' AND evt_block_time < TIMESTAMP '{{end_date}}'
    GROUP BY 1,2,3
    UNION ALL
    SELECT date_trunc('{{granularity}}', evt_block_time) AS timestamp, 'morpho_blue_ethereum' AS protocol, 'supply' AS event_type, COUNT(*) AS event_count
    FROM morpho_blue_ethereum.MorphoBlue_evt_Supply
    WHERE evt_block_time >= TIMESTAMP '{{start_date}}' AND evt_block_time < TIMESTAMP '{{end_date}}'
    GROUP BY 1,2,3
    UNION ALL
    SELECT date_trunc('{{granularity}}', evt_block_time) AS timestamp, 'morpho_blue_ethereum' AS protocol, 'borrow' AS event_type, COUNT(*) AS event_count
    FROM morpho_blue_ethereum.MorphoBlue_evt_Borrow
    WHERE evt_block_time >= TIMESTAMP '{{start_date}}' AND evt_block_time < TIMESTAMP '{{end_date}}'
    GROUP BY 1,2,3
    UNION ALL
    SELECT date_trunc('{{granularity}}', evt_block_time) AS timestamp, 'morpho_blue_ethereum' AS protocol, 'repay' AS event_type, COUNT(*) AS event_count
    FROM morpho_blue_ethereum.MorphoBlue_evt_Repay
    WHERE evt_block_time >= TIMESTAMP '{{start_date}}' AND evt_block_time < TIMESTAMP '{{end_date}}'
    GROUP BY 1,2,3
    UNION ALL
    SELECT date_trunc('{{granularity}}', evt_block_time) AS timestamp, 'morpho_blue_ethereum' AS protocol, 'liquidation' AS event_type, COUNT(*) AS event_count
    FROM morpho_blue_ethereum.MorphoBlue_evt_Liquidate
    WHERE evt_block_time >= TIMESTAMP '{{start_date}}' AND evt_block_time < TIMESTAMP '{{end_date}}'
    GROUP BY 1,2,3
    UNION ALL
    SELECT date_trunc('{{granularity}}', evt_block_time) AS timestamp, 'spark_protocol_ethereum' AS protocol, 'supply' AS event_type, COUNT(*) AS event_count
    FROM spark_protocol_ethereum.Pool_evt_Supply
    WHERE evt_block_time >= TIMESTAMP '{{start_date}}' AND evt_block_time < TIMESTAMP '{{end_date}}'
    GROUP BY 1,2,3
    UNION ALL
    SELECT date_trunc('{{granularity}}', evt_block_time) AS timestamp, 'spark_protocol_ethereum' AS protocol, 'borrow' AS event_type, COUNT(*) AS event_count
    FROM spark_protocol_ethereum.Pool_evt_Borrow
    WHERE evt_block_time >= TIMESTAMP '{{start_date}}' AND evt_block_time < TIMESTAMP '{{end_date}}'
    GROUP BY 1,2,3
    UNION ALL
    SELECT date_trunc('{{granularity}}', evt_block_time) AS timestamp, 'spark_protocol_ethereum' AS protocol, 'repay' AS event_type, COUNT(*) AS event_count
    FROM spark_protocol_ethereum.Pool_evt_Repay
    WHERE evt_block_time >= TIMESTAMP '{{start_date}}' AND evt_block_time < TIMESTAMP '{{end_date}}'
    GROUP BY 1,2,3
    UNION ALL
    SELECT date_trunc('{{granularity}}', evt_block_time) AS timestamp, 'spark_protocol_ethereum' AS protocol, 'liquidation' AS event_type, COUNT(*) AS event_count
    FROM spark_protocol_ethereum.Pool_evt_LiquidationCall
    WHERE evt_block_time >= TIMESTAMP '{{start_date}}' AND evt_block_time < TIMESTAMP '{{end_date}}'
    GROUP BY 1,2,3
)
SELECT
    timestamp,
    'defi_liquidation_event_count' AS metric_name,
    'ethereum' AS chain,
    protocol AS asset,
    SUM(event_count) AS value,
    'count' AS unit,
    '{{output_granularity}}' AS granularity
FROM defi_events
WHERE event_type = 'liquidation'
GROUP BY 1,2,3,4,6,7
HAVING SUM(event_count) <> 0
ORDER BY 1,4;
