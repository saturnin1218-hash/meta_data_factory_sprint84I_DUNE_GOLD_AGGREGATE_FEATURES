# Sprint 72E.2 — DIA ChartPoints Bronze Integration

- Corrige le parser Bronze DIA pour lire la réponse documentée `DataPoints -> Series -> columns/values` de `/v1/chartPoints/{filter}/{exchange}/{symbol}`.
- Conserve les points historiques DIA dans Bronze avec `dia_filter`, `dia_symbol`, `dia_exchange`, `source_timestamp`, `available_at` et `payload_hash`.
- Ajoute un test de non-régression sur la forme officielle DIA `columns/values`.
- Aucun `feature_*` ajouté dans le Bronze : les features restent générées au merge cross-exchange.
