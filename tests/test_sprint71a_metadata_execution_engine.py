import pandas as pd
import pytest

from meta_data_factory.governance.metadata_engine import (
    MetadataExecutionError,
    build_execution_plan,
    execute_metadata_rules_pandas,
    quote_identifier,
    render_sql_template,
)
from meta_data_factory.governance.metadata_rules import MetadataRulePolicyError


def test_71a_safe_template_renderer_quotes_identifiers_and_blocks_unknowns():
    sql = render_sql_template(
        "select {{ output_col }} from {{ source_table }}",
        {"output_col": "feature_spread", "source_table": "gold_tmp"},
    )
    assert sql == 'select "feature_spread" from "gold_tmp"'
    with pytest.raises(MetadataExecutionError, match="inconnus"):
        render_sql_template("select {{ missing }}", {})
    with pytest.raises(MetadataExecutionError, match="non sûr"):
        quote_identifier("close; drop table gold")


def test_71a_execution_plan_is_topological_typed_and_deterministic():
    rules = [
        {"rule_id": "b", "output_column": "feature_b", "source_column": "close", "depends_on_rules": ["a"], "target_data_type": "float64"},
        {"rule_id": "a", "output_column": "feature_a", "literal": 1, "target_data_type": "int64"},
    ]
    p1 = build_execution_plan(rules).to_dict()
    p2 = build_execution_plan(rules).to_dict()
    assert p1["execution_order"] == ["a", "b"]
    assert p1["target_data_types"] == {"feature_b": "float64", "feature_a": "Int64"}
    assert p1["plan_hash"] == p2["plan_hash"]


def test_71a_execute_rules_logs_rows_nulls_hashes_and_casts():
    df = pd.DataFrame({"close": [10.0, 11.0], "open": [9.0, 10.0]})
    rules = [
        {"rule_id": "range", "output_column": "feature_range", "pandas_expr": "close - open", "target_data_type": "float64"},
        {"rule_id": "flag", "output_column": "feature_flag", "pandas_expr": "feature_range > 0", "depends_on_columns": ["feature_range"], "target_data_type": "boolean"},
    ]
    out, report = execute_metadata_rules_pandas(df, rules)
    assert out["feature_range"].tolist() == [1.0, 1.0]
    assert str(out["feature_flag"].dtype) == "boolean"
    assert report["status"] == "passed"
    assert [x["rule_id"] for x in report["execution_log"]] == ["range", "flag"]
    assert all(x["rows_in"] == 2 and x["rows_out"] == 2 and x["rule_hash"] for x in report["execution_log"])
    assert report["idempotence_hash"]


def test_71a_engine_reuses_pit_guard_and_rejects_future_rules():
    with pytest.raises(MetadataRulePolicyError, match="LEAD"):
        build_execution_plan([
            {"rule_id": "bad", "output_column": "next_close", "expression": "LEAD(close) OVER (ORDER BY timestamp)"}
        ])
