from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from meta_data_factory.sources.dune.bronze import raw_to_bronze_frame, write_many_dune_bronze
from meta_data_factory.sources.dune.config import load_dune_config


def test_sprint84h_raw_duplicates_are_deduplicated_by_economic_identity_key() -> None:
    cfg = load_dune_config("config/dune/dune_metrics.yml")["bridge_chain_netflow"]
    raw_payload = {
        "rows": [
            {"timestamp": "2024-01-01T00:00:00Z", "metric_name": "bridge_chain_netflow", "chain": "ethereum", "asset": "net_bridge_flow_usd", "value": 1, "unit": "usd", "granularity": "4h"},
            {"timestamp": "2024-01-01T00:00:00Z", "metric_name": "bridge_chain_netflow", "chain": "ethereum", "asset": "net_bridge_flow_usd", "value": 2, "unit": "usd", "granularity": "4h"},
        ]
    }
    raw_manifest = {"executed_at": "2026-05-24T14:00:00Z", "publication_lag": "4h", "raw_sha256": "x"}
    df, diag = raw_to_bronze_frame(raw_payload, raw_manifest, cfg, start="2024-01-01", end="2024-01-02", granularity="4h")
    assert len(df) == 1
    assert float(df.iloc[0]["value"]) == 2.0
    assert diag["duplicate_count"] == 0
    assert diag["duplicate_count_before_economic_dedup"] == 1
    assert diag["economic_identity_key"] == ["timestamp", "metric_name", "granularity", "chain", "asset"]


def test_sprint84h_append_overlap_does_not_raise_duplicate_error(tmp_path: Path, monkeypatch) -> None:
    metric = "bridge_chain_netflow"
    raw_root = tmp_path / "raw"
    bronze_root = tmp_path / "bronze"
    raw_dir = raw_root / "dune" / metric / "4h" / "2024" / "01"
    raw_dir.mkdir(parents=True)
    raw_path = raw_dir / f"dune_{metric}_4h_2024-01.json"
    manifest_path = raw_dir / f"dune_{metric}_4h_2024-01.manifest.json"
    raw_path.write_text(json.dumps({"rows": [
        {"timestamp": "2024-01-01T00:00:00Z", "metric_name": metric, "chain": "eth", "asset": "net", "value": 1, "unit": "usd", "granularity": "4h"},
        {"timestamp": "2024-01-01T00:00:00Z", "metric_name": metric, "chain": "eth", "asset": "net", "value": 1, "unit": "usd", "granularity": "4h"},
    ]}), encoding="utf-8")
    manifest_path.write_text(json.dumps({"metric": metric, "executed_at": "2026-05-24T14:00:00Z", "publication_lag": "4h", "raw_sha256": "raw1"}), encoding="utf-8")

    def fake_to_parquet(self, path, index=False):
        Path(path).write_bytes(self.to_csv(index=index).encode("utf-8"))

    monkeypatch.setattr(pd.DataFrame, "to_parquet", fake_to_parquet)
    res = write_many_dune_bronze([metric], start="2024-01-01", end="2024-01-03", raw_root=raw_root, bronze_root=bronze_root, config_path="config/dune/dune_metrics.yml", granularity="4h", overwrite=True)[0]
    manifest = json.loads(Path(res.manifest_path).read_text(encoding="utf-8"))
    assert manifest["qa"]["duplicate_count"] == 0
    assert manifest["qa"]["deduplicated_raw_count"] == 1
    assert manifest["economic_identity_key"] == ["timestamp", "metric_name", "granularity", "chain", "asset"]
