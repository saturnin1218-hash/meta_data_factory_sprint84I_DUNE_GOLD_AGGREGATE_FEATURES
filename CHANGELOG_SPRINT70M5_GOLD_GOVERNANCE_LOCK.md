# Sprint 70M5 — Gold Anti-Leakage Governance Lock

- Ajout d'un contrat de gouvernance Gold bloquant : registry strict-pass, zéro colonne non enregistrée, aucune source non-PIT.
- `silver-global-export` et `gold-final-multisource-clean` exécutent désormais la governance stricte par défaut.
- Ajout d'un test d'intégration anti-leakage end-to-end : une révision macro future injectée dans le merge Silver ne peut pas contaminer une ligne Gold antérieure à son `effective_available_at`.
- README complété avec la politique PIT/Gold : UTC, `timestamp == decision_timestamp`, `available_at <= decision_timestamp`, merge backward-only, interdiction `_x/_y`, interdiction alpha/label/target dans Gold propre.
