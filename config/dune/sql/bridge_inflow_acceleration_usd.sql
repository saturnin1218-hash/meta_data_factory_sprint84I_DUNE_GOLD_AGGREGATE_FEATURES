-- Sprint84A.1 Bloc A Bridge Flows — production candidate.
-- Source table validated on Dune: bridges_evms.flows
-- Validated columns: deposit_block_time, deposit_chain, withdrawal_chain, amount_usd.
-- Required canonical output schema: timestamp, metric_name, chain, asset, value, unit, granularity.

WITH inflows AS (
    SELECT
        date_trunc('{{granularity}}', deposit_block_time) AS timestamp,
        lower(withdrawal_chain) AS chain,
        sum(cast(amount_usd AS double)) AS bridge_inflow_usd
    FROM bridges_evms.flows
    WHERE deposit_block_time >= TIMESTAMP '{{start_date}}'
      AND deposit_block_time < TIMESTAMP '{{end_date}}'
      AND withdrawal_chain IS NOT NULL
      AND amount_usd IS NOT NULL
    GROUP BY 1, 2
),
scored AS (
    SELECT
        timestamp,
        chain,
        bridge_inflow_usd - lag(bridge_inflow_usd) OVER (PARTITION BY chain ORDER BY timestamp) AS acceleration_usd
    FROM inflows
)
SELECT
    timestamp,
    'bridge_inflow_acceleration_usd' AS metric_name,
    chain,
    'ALL' AS asset,
    coalesce(acceleration_usd, 0) AS value,
    'USD' AS unit,
    '{{output_granularity}}' AS granularity
FROM scored
ORDER BY 1, 3;
