-- Sprint84A.1 Bloc A Bridge Flows — production candidate.
-- Source table validated on Dune: bridges_evms.flows
-- Validated columns: deposit_block_time, deposit_chain, withdrawal_chain, amount_usd.
-- Required canonical output schema: timestamp, metric_name, chain, asset, value, unit, granularity.

WITH flow_base AS (
    SELECT
        date_trunc('{{granularity}}', deposit_block_time) AS timestamp,
        lower(deposit_chain) AS source_chain,
        lower(withdrawal_chain) AS destination_chain,
        cast(amount_usd AS double) AS amount_usd
    FROM bridges_evms.flows
    WHERE deposit_block_time >= TIMESTAMP '{{start_date}}'
      AND deposit_block_time < TIMESTAMP '{{end_date}}'
      AND amount_usd IS NOT NULL
),
inflows AS (
    SELECT timestamp, destination_chain AS chain, sum(amount_usd) AS bridge_inflow_usd
    FROM flow_base
    WHERE destination_chain IS NOT NULL
    GROUP BY 1, 2
),
outflows AS (
    SELECT timestamp, source_chain AS chain, sum(amount_usd) AS bridge_outflow_usd
    FROM flow_base
    WHERE source_chain IS NOT NULL
    GROUP BY 1, 2
),
merged AS (
    SELECT
        coalesce(i.timestamp, o.timestamp) AS timestamp,
        coalesce(i.chain, o.chain) AS chain,
        coalesce(i.bridge_inflow_usd, 0) AS bridge_inflow_usd,
        coalesce(o.bridge_outflow_usd, 0) AS bridge_outflow_usd
    FROM inflows i
    FULL OUTER JOIN outflows o
      ON i.timestamp = o.timestamp
     AND i.chain = o.chain
)

SELECT
    timestamp,
    'net_bridge_flow_usd' AS metric_name,
    chain,
    'ALL' AS asset,
    bridge_inflow_usd - bridge_outflow_usd AS value,
    'USD' AS unit,
    '{{output_granularity}}' AS granularity
FROM merged
WHERE bridge_inflow_usd <> 0 OR bridge_outflow_usd <> 0
ORDER BY 1, 3;
