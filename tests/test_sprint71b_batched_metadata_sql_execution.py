from __future__ import annotations

import pandas as pd

from meta_data_factory.governance.metadata_engine import (
    build_batched_select_sql,
    build_execution_plan,
    execute_metadata_rules_pandas,
    execute_metadata_rules_pandas_batched,
)


def test_sprint71b_groups_independent_rules_by_dag_rank():
    rules = [
        {"rule_id": "r1", "output_column": "a", "pandas_expr": "x + 1", "expression": "source.x + 1", "target_data_type": "float64"},
        {"rule_id": "r2", "output_column": "b", "pandas_expr": "x * 2", "expression": "source.x * 2", "target_data_type": "float64"},
        {"rule_id": "r3", "output_column": "c", "pandas_expr": "a + b", "expression": "source.a + source.b", "depends_on_columns": ["a", "b"], "target_data_type": "float64"},
    ]
    plan = build_execution_plan(rules)
    assert plan.execution_ranks == {"1": ["r1", "r2"], "2": ["r3"]}
    assert plan.rule_execution_rank == {"r1": 1, "r2": 1, "r3": 2}


def test_sprint71b_batched_executor_matches_sequential_and_reduces_queries():
    df = pd.DataFrame({"x": [1.0, 2.0, 3.0]})
    rules = [
        {"rule_id": "r1", "output_column": "a", "pandas_expr": "x + 1", "expression": "source.x + 1", "target_data_type": "float64"},
        {"rule_id": "r2", "output_column": "b", "pandas_expr": "x * 2", "expression": "source.x * 2", "target_data_type": "float64"},
        {"rule_id": "r3", "output_column": "c", "pandas_expr": "a + b", "expression": "source.a + source.b", "depends_on_columns": ["a", "b"], "target_data_type": "float64"},
    ]
    seq, seq_report = execute_metadata_rules_pandas(df, rules)
    batched, report = execute_metadata_rules_pandas_batched(df, rules)
    pd.testing.assert_frame_equal(seq, batched)
    assert seq_report["query_count"] == 3
    assert report["query_count"] == 2
    assert report["query_reduction_ratio"] == 1.5
    assert report["execution_log"][0]["rule_ids"] == ["r1", "r2"]
    assert report["execution_log"][0]["sql_rendered"].startswith("SELECT")


def test_sprint71b_batched_select_sql_renders_one_select_per_rank():
    sql = build_batched_select_sql(
        "gold_temp",
        [
            {"rule_id": "r1", "output_column": "a", "expression": "source.x + 1", "execution_rank": 1},
            {"rule_id": "r2", "output_column": "b", "expression": "source.y * 2", "execution_rank": 1},
            {"rule_id": "r3", "output_column": "c", "expression": "source.a + source.b", "execution_rank": 2},
        ],
        1,
    )
    assert 'FROM "gold_temp" AS source' in sql
    assert 'source.x + 1 AS "a"' in sql
    assert 'source.y * 2 AS "b"' in sql
    assert 'source.a + source.b AS "c"' not in sql
