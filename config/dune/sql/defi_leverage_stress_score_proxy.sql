-- Sprint84A.3 Bloc D DeFi Leverage — stress score proxy.
-- Proxy = liquidation_event_count + 0.5 * max(borrow_event_count - repay_event_count, 0), by protocol.
-- Safe for regime context as a counts-based stress proxy. Raw notional/USD normalization deferred.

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
, pivoted AS (
    SELECT
        timestamp,
        protocol,
        SUM(CASE WHEN event_type = 'borrow' THEN event_count ELSE 0 END) AS borrow_event_count,
        SUM(CASE WHEN event_type = 'repay' THEN event_count ELSE 0 END) AS repay_event_count,
        SUM(CASE WHEN event_type = 'liquidation' THEN event_count ELSE 0 END) AS liquidation_event_count
    FROM defi_events
    GROUP BY 1,2
)
SELECT
    timestamp,
    'defi_leverage_stress_score_proxy' AS metric_name,
    'ethereum' AS chain,
    protocol AS asset,
    liquidation_event_count + 0.5 * GREATEST(borrow_event_count - repay_event_count, 0) AS value,
    'score' AS unit,
    '{{output_granularity}}' AS granularity
FROM pivoted
WHERE borrow_event_count <> 0 OR repay_event_count <> 0 OR liquidation_event_count <> 0
ORDER BY 1,4;
