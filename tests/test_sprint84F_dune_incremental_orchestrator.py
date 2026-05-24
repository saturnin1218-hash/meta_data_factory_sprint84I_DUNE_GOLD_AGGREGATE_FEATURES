from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

pytest.importorskip("pyarrow")

from meta_data_factory.sources.dune.incremental import plan_dune_incremental_windows, run_dune_incremental_orchestrator
from meta_data_factory.sources.dune.config import load_dune_config, select_metrics
from meta_data_factory.sources.dune.bronze import write_dune_bronze_metric


def _write_raw(root: Path, metric: str, token: str, rows: list[dict]) -> None:
    base = root / "dune" / metric / "1d" / token[:4] / token[5:]
    base.mkdir(parents=True, exist_ok=True)
    stem = f"dune_{metric}_1d_{token}"
    raw = {"rows": rows}
    raw_path = base / f"{stem}.json"
    raw_path.write_text(json.dumps(raw), encoding="utf-8")
    manifest = {
        "storage_layer": "raw",
        "source": "dune",
        "metric": metric,
        "granularity": "1d",
        "start": f"{token}-01",
        "end": "2024-02-01",
        "query_hash": "qhash",
        "execution_id": "exec1",
        "executed_at": "2024-02-02T00:00:00Z",
        "raw_sha256": "rawhash",
        "publication_lag": "4h",
    }
    (base / f"{stem}.manifest.json").write_text(json.dumps(manifest), encoding="utf-8")


def test_dune_incremental_planner_marks_missing_partitions(tmp_path: Path):
    windows = plan_dune_incremental_windows(
        metrics=["stablecoin_velocity"],
        start="2024-01-01",
        end="2024-03-01",
        granularity="1d",
        config_path="config/dune/dune_metrics.yml",
        raw_root=tmp_path / "raw",
        bronze_root=tmp_path / "bronze",
    )
    assert len(windows) == 2
    assert {w.date_token for w in windows} == {"2024-01", "2024-02"}
    assert all(w.action == "fetch_bronze_merge" for w in windows)
    assert all("missing_raw_manifest" in w.reasons for w in windows)


def test_dune_incremental_dry_run_is_side_effect_free(tmp_path: Path):
    result = run_dune_incremental_orchestrator(
        metrics=["stablecoin_velocity"],
        start="2024-01-01",
        end="2024-02-01",
        granularity="1d",
        config_path="config/dune/dune_metrics.yml",
        raw_root=tmp_path / "raw",
        bronze_root=tmp_path / "bronze",
        journal_root=tmp_path / "journal",
        lock_root=tmp_path / "locks",
        dry_run=True,
        skip_silver=True,
    )
    assert result.status == "planned"
    assert result.dry_run is True
    assert result.fetch_results == []
    assert not (tmp_path / "journal" / "journal.jsonl").exists()


def test_dune_bronze_append_only_deduplicates_existing_partition(tmp_path: Path):
    metric = "stablecoin_velocity"
    cfg = select_metrics(load_dune_config("config/dune/dune_metrics.yml"), [metric])[0]
    row1 = {"timestamp": "2024-01-01T00:00:00Z", "metric_name": metric, "chain": "ethereum", "asset": "USDC", "value": 1.0, "unit": "ratio", "granularity": "1d"}
    row1b = {"timestamp": "2024-01-01T00:00:00Z", "metric_name": metric, "chain": "ethereum", "asset": "USDC", "value": 2.0, "unit": "ratio", "granularity": "1d"}
    row2 = {"timestamp": "2024-01-02T00:00:00Z", "metric_name": metric, "chain": "ethereum", "asset": "USDC", "value": 3.0, "unit": "ratio", "granularity": "1d"}

    _write_raw(tmp_path / "raw", metric, "2024-01", [row1])
    first = write_dune_bronze_metric(cfg, start="2024-01-01", end="2024-02-01", raw_root=tmp_path / "raw", bronze_root=tmp_path / "bronze", granularity="1d")
    assert first.status == "written"

    _write_raw(tmp_path / "raw", metric, "2024-01", [row1b, row2])
    second = write_dune_bronze_metric(cfg, start="2024-01-01", end="2024-02-01", raw_root=tmp_path / "raw", bronze_root=tmp_path / "bronze", granularity="1d", append_only=True)
    df = pd.read_parquet(second.bronze_path)
    assert len(df) == 2
    assert float(df.loc[df["timestamp"] == pd.Timestamp("2024-01-01", tz="UTC"), "value"].iloc[0]) == 2.0
    manifest = json.loads(Path(second.manifest_path).read_text(encoding="utf-8"))
    assert manifest["append_only_write"]["append_only"] is True
    assert manifest["append_only_write"]["deduplicated_row_count"] >= 1
