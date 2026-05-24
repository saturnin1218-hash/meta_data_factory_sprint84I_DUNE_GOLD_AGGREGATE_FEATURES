from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

pytest.importorskip("pyarrow")

from meta_data_factory.sources.dune.bronze import write_many_dune_bronze


def _raw_paths(raw_root: Path, metric: str = "bridge_chain_netflow", gran: str = "4h") -> tuple[Path, Path]:
    base = raw_root / "dune" / metric / gran / "2024" / "01"
    base.mkdir(parents=True, exist_ok=True)
    stem = f"dune_{metric}_{gran}_2024-01"
    return base / f"{stem}.json", base / f"{stem}.manifest.json"


def _write_raw_window(raw_root: Path, *, start: str, end: str, rows: list[dict], exec_id: str, raw_sha: str) -> None:
    metric = "bridge_chain_netflow"
    gran = "4h"
    raw_path, manifest_path = _raw_paths(raw_root, metric, gran)
    existing_rows = []
    windows = []
    if raw_path.exists():
        existing_rows = json.loads(raw_path.read_text(encoding="utf-8")).get("rows", [])
    if manifest_path.exists():
        windows = json.loads(manifest_path.read_text(encoding="utf-8")).get("raw_window_coverage", [])
    raw_path.write_text(json.dumps({"source": "dune", "metric": metric, "rows": [*existing_rows, *rows]}), encoding="utf-8")
    windows.append({"start": start, "end": end, "granularity": gran, "execution_id": exec_id, "row_count": len(rows)})
    manifest = {
        "storage_layer": "raw",
        "source": "dune",
        "metric": metric,
        "granularity": gran,
        "start": start,
        "end": end,
        "query_hash": "qhash84g",
        "execution_id": exec_id,
        "executed_at": "2024-01-07T00:00:00Z",
        "raw_sha256": raw_sha,
        "publication_lag": "4h",
        "tolerance": "48h",
        "raw_window_coverage": windows,
    }
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")


def _row(ts: str, value: float) -> dict:
    return {
        "timestamp": ts,
        "metric_name": "bridge_chain_netflow",
        "chain": "ethereum",
        "asset": "ALL",
        "value": value,
        "unit": "USD",
        "granularity": "4h",
    }


def test_sprint84g_bronze_accepts_new_window_without_invalidating_month_partition(tmp_path: Path) -> None:
    raw_root = tmp_path / "raw"
    bronze_root = tmp_path / "bronze"

    _write_raw_window(
        raw_root,
        start="2024-01-01",
        end="2024-01-04",
        rows=[_row("2024-01-01T00:00:00Z", 1.0), _row("2024-01-01T04:00:00Z", 2.0)],
        exec_id="exec_1",
        raw_sha="a" * 64,
    )
    first = write_many_dune_bronze(
        ["bridge_chain_netflow"],
        start="2024-01-01",
        end="2024-01-04",
        raw_root=raw_root,
        bronze_root=bronze_root,
        config_path="config/dune/dune_metrics.yml",
        granularity="4h",
        append_only=True,
    )[0]
    assert first.status == "written"

    _write_raw_window(
        raw_root,
        start="2024-01-04",
        end="2024-01-06",
        rows=[_row("2024-01-04T00:00:00Z", 3.0), _row("2024-01-04T04:00:00Z", 4.0)],
        exec_id="exec_2",
        raw_sha="b" * 64,
    )
    second = write_many_dune_bronze(
        ["bridge_chain_netflow"],
        start="2024-01-04",
        end="2024-01-06",
        raw_root=raw_root,
        bronze_root=bronze_root,
        config_path="config/dune/dune_metrics.yml",
        granularity="4h",
        reuse_bronze=True,
        append_only=True,
    )[0]
    assert second.status == "written"
    df = pd.read_parquet(second.bronze_path)
    assert len(df) == 4
    manifest = json.loads(Path(second.manifest_path).read_text(encoding="utf-8"))
    assert manifest["bronze_cache_scope"] == "partition_contract_plus_window_fingerprints"
    assert "2024-01-01|2024-01-04|4h" in manifest["bronze_window_fingerprints"]
    assert "2024-01-04|2024-01-06|4h" in manifest["bronze_window_fingerprints"]

    third = write_many_dune_bronze(
        ["bridge_chain_netflow"],
        start="2024-01-04",
        end="2024-01-06",
        raw_root=raw_root,
        bronze_root=bronze_root,
        config_path="config/dune/dune_metrics.yml",
        granularity="4h",
        reuse_bronze=True,
        append_only=True,
    )[0]
    assert third.status == "skipped_exists"
    assert third.skipped_reason == "reuse_bronze_window_fingerprint_match"
