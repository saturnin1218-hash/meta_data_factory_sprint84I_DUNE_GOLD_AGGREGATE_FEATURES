import pytest

from meta_data_factory.governance.metadata_rules import (
    MetadataRule,
    MetadataRulePolicyError,
    build_rule_dag,
    enforce_metadata_rules,
    validate_metadata_rules,
)


def test_70m6_rejects_lead_and_following_in_gold_rules():
    result = validate_metadata_rules([
        {
            "rule_id": "future_close",
            "output_column": "next_close",
            "expression": "LEAD(close) OVER (PARTITION BY symbol ORDER BY timestamp)",
            "pit_safe": True,
        },
        {
            "rule_id": "future_status",
            "output_column": "time_to_next_status",
            "expression": "last_value(status) over (order by timestamp rows between current row and unbounded following)",
            "pit_safe": True,
        },
    ])
    assert result["status"] == "failed"
    joined = " | ".join(result["errors"]).lower()
    assert "lead" in joined
    assert "unbounded following" in joined or "following" in joined
    assert "next" in joined


def test_70m6_topological_order_uses_rule_and_column_dependencies():
    ordered = build_rule_dag([
        MetadataRule(rule_id="r3", output_column="feature_c", depends_on_columns=("feature_b",)),
        MetadataRule(rule_id="r1", output_column="feature_a", expression="close - open"),
        MetadataRule(rule_id="r2", output_column="feature_b", depends_on_rules=("r1",)),
    ])
    assert [r.rule_id for r in ordered] == ["r1", "r2", "r3"]


def test_70m6_rejects_unknown_dependency():
    with pytest.raises(MetadataRulePolicyError, match="inconnues"):
        build_rule_dag([
            MetadataRule(rule_id="r1", output_column="feature_a", depends_on_rules=("missing",)),
        ])


def test_70m6_rejects_dependency_cycle():
    with pytest.raises(MetadataRulePolicyError, match="cycle"):
        build_rule_dag([
            MetadataRule(rule_id="r1", output_column="feature_a", depends_on_rules=("r2",)),
            MetadataRule(rule_id="r2", output_column="feature_b", depends_on_rules=("r1",)),
        ])


def test_70m6_enforce_accepts_pit_safe_past_only_rules():
    result = enforce_metadata_rules([
        {
            "rule_id": "spread_pct",
            "output_column": "feature_spread_pct",
            "expression": "(ask - bid) / mid",
            "depends_on_columns": ["ask", "bid", "mid"],
            "pit_safe": True,
        },
        {
            "rule_id": "spread_zscore_past",
            "output_column": "feature_spread_zscore_past",
            "expression": "avg(feature_spread_pct) over (order by timestamp rows between 24 preceding and current row)",
            "depends_on_columns": ["feature_spread_pct"],
            "pit_safe": True,
        },
    ])
    assert result["status"] == "passed"
    assert result["execution_order"] == ["spread_pct", "spread_zscore_past"]
