-- Sprint84A.1 Bloc A Bridge Flows — production candidate.
-- Source table validated on Dune: bridges_evms.flows
-- Validated columns: deposit_block_time, deposit_chain, withdrawal_chain, amount_usd.
-- Required canonical output schema: timestamp, metric_name, chain, asset, value, unit, granularity.

SELECT
    date_trunc('{{granularity}}', deposit_block_time) AS timestamp,
    'bridge_inflow_usd' AS metric_name,
    lower(withdrawal_chain) AS chain,
    'ALL' AS asset,
    sum(cast(amount_usd AS double)) AS value,
    'USD' AS unit,
    '{{output_granularity}}' AS granularity
FROM bridges_evms.flows
WHERE deposit_block_time >= TIMESTAMP '{{start_date}}'
  AND deposit_block_time < TIMESTAMP '{{end_date}}'
  AND withdrawal_chain IS NOT NULL
  AND amount_usd IS NOT NULL
GROUP BY 1, 3
HAVING sum(cast(amount_usd AS double)) <> 0
ORDER BY 1, 3;
