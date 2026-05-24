from meta_data_factory.sources.dune.sql_manager import render_sql
from meta_data_factory.sources.dune.schemas import SUPPORTED_GRANULARITIES
from meta_data_factory.sources.dune.incremental import plan_dune_incremental_windows


def test_supported_granularities_include_4h():
    assert SUPPORTED_GRANULARITIES["4h"] == "hour"


def test_render_sql_rewrites_4h_date_bucket_and_outputs_4h():
    sql = "SELECT date_trunc('{{granularity}}', block_time) AS timestamp, '{{output_granularity}}' AS granularity FROM t"
    rendered = render_sql(sql, start="2024-01-01", end="2024-01-02", granularity="4h")
    assert "date_add('hour', 4 *" in rendered
    assert "date_trunc('day', block_time)" in rendered
    assert "'4h' AS granularity" in rendered
    assert "date_trunc('4h'" not in rendered


def test_incremental_planner_accepts_4h(tmp_path):
    planned = plan_dune_incremental_windows(
        metrics=["bridge_chain_netflow"],
        start="2024-01-01",
        end="2024-01-04",
        granularity="4h",
        raw_root=tmp_path / "raw",
        bronze_root=tmp_path / "bronze",
        silver_output_root=tmp_path / "silver",
        symbol="BTCUSDT",
        interval="1h",
        require_silver=True,
    )
    assert len(planned) == 1
    assert planned[0].granularity == "4h"
    assert "/4h/" in planned[0].raw_manifest_path.replace("\\\\", "/")
    assert planned[0].action == "fetch_bronze_merge"
