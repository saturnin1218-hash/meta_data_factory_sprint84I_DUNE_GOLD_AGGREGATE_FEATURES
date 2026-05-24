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
global AS (
    SELECT timestamp, sum(bridge_inflow_usd) AS global_bridge_inflow_usd
    FROM inflows
    GROUP BY 1
)
SELECT
    i.timestamp,
    'chain_bridge_inflow_share' AS metric_name,
    i.chain,
    'ALL' AS asset,
    i.bridge_inflow_usd / nullif(g.global_bridge_inflow_usd, 0) AS value,
    'ratio' AS unit,
    '{{output_granularity}}' AS granularity
FROM inflows i
JOIN global g ON i.timestamp = g.timestamp
WHERE g.global_bridge_inflow_usd > 0
ORDER BY 1, 3;
