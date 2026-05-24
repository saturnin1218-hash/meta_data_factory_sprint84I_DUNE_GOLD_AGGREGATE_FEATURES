# Sprint 70M6 — Metadata Rules PIT Guard + DAG Executor

Objectif : verrouiller la couche Gold contre le lookahead caché provenant de règles déclaratives `metadata_rules`.

## Ajouts

- Guard PIT sur les règles metadata Gold clean.
- Interdiction par défaut dans Gold de :
  - `LEAD()`
  - `FOLLOWING`
  - `UNBOUNDED FOLLOWING`
  - fenêtres `ROWS/RANGE ... FOLLOWING`
  - colonnes `next_*`, `future_*`, `target_*`, `label_*`, `time_to_next_*`, `next_event`.
- DAG executor logique : tri topologique par `depends_on_rules` et par dépendances de colonnes dérivées.
- Détection de :
  - rule_id dupliqué
  - output_column dupliquée
  - dépendance inconnue
  - cycle de dépendance
  - règle non PIT-safe dans Gold.
- Manifest Gold enrichi avec `metadata_rules_contract`.

## Convention

Les règles future-looking doivent être déplacées dans une couche séparée : `labels`, `targets`, ou `backtest_only`. Elles ne sont jamais autorisées dans Gold clean.
