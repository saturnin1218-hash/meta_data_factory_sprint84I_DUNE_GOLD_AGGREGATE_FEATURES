# Sprint 70M4 — Gold Temporal Contract Lock

Objectif : empêcher toute régression de timezone et de causalité temporelle dans le Gold final.

## Ajouts

- QA Gold obligatoire `gold_temporal_contract` dans le manifest.
- Toutes les colonnes datetime doivent être timezone-aware UTC.
- Rejet des colonnes datetime naïves.
- Rejet des colonnes datetime non-UTC.
- Contrôle `timestamp == decision_timestamp` quand les deux colonnes existent.
- Contrôle `available_at / feature_available_at / merge_available_at / published_at <= decision_timestamp`.
- Exception documentée pour `deribit_opt_hist_available_at`, qui représente le top-of-next-bar brut Deribit ; la clé causale validée est `deribit_opt_hist_merge_available_at`.

## Tests

- `test_70m4_gold_temporal_contract_accepts_utc_and_causal_available_at`
- `test_70m4_gold_temporal_contract_rejects_naive_datetime`
- `test_70m4_gold_temporal_contract_rejects_future_available_at`

Résultat local : `224 passed, 5 skipped`.
