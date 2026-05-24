# Sprint 84C.1 — Bronze metric_name hotfix

Correction:
- `metric_name` doit être exactement égal au nom de métrique demandé par `dune-raw-to-bronze`.
- Le schéma canonique reste inchangé:
  - timestamp
  - metric_name
  - asset
  - chain
  - value
  - unit
  - granularity

Pourquoi:
Le Raw validait, mais Bronze rejetait par exemple:
`metric_name inattendu: ['bridge_flow_usd'] attendu_un_de=['bridge_flows_by_route']`.

Après ce patch:
- bridge_flows_by_route.sql retourne `metric_name = 'bridge_flows_by_route'`
- bridge_chain_netflow.sql retourne `metric_name = 'bridge_chain_netflow'`
- etc.
