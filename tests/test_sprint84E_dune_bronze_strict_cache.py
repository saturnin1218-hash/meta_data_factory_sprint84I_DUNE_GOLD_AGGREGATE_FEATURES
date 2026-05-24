from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from meta_data_factory.sources.dune.bronze import DuneBronzeError, write_many_dune_bronze


def _payload(metric: str = "btc_cex_netflow", value: str = "12.5") -> dict:
    return {
        "source": "dune",
        "metric": metric,
        "rows": [
            {
                "timestamp": "2024-01-01T00:00:00Z",
                "metric_name": metric,
                "chain": "bitcoin",
                "asset": "BTC",
                "value": value,
                "unit": "BTC",
                "granularity": "1h",
            }
        ],
    }


def _manifest(metric: str = "btc_cex_netflow", raw_sha256: str = "b" * 64) -> dict:
    return {
        "storage_layer": "raw",
        "source": "dune",
        "metric": metric,
        "granularity": "1h",
        "query_id": 0,
        "execution_id": "exec_123",
        "query_hash": "a" * 64,
        "executed_at": "2024-01-02T00:00:00Z",
        "publication_lag": "4h",
        "tolerance": "48h",
        "raw_sha256": raw_sha256,
    }


def _write_raw(raw_root: Path, metric: str, manifest: dict | None = None) -> None:
    raw_dir = raw_root / "dune" / metric / "1h" / "2024" / "01"
    raw_dir.mkdir(parents=True, exist_ok=True)
    stem = f"dune_{metric}_1h_2024-01"
    (raw_dir / f"{stem}.json").write_text(json.dumps(_payload(metric)), encoding="utf-8")
    (raw_dir / f"{stem}.manifest.json").write_text(json.dumps(manifest or _manifest(metric)), encoding="utf-8")


def test_sprint84e_reuse_bronze_skips_only_when_strict_fingerprint_matches(tmp_path: Path, monkeypatch) -> None:
    metric = "btc_cex_netflow"
    raw_root = tmp_path / "raw"
    bronze_root = tmp_path / "bronze"
    _write_raw(raw_root, metric)

    def fake_to_parquet(self, path, index=False):
        Path(path).write_bytes(self.to_csv(index=index).encode("utf-8"))

    monkeypatch.setattr(pd.DataFrame, "to_parquet", fake_to_parquet)
    first = write_many_dune_bronze(
        [metric],
        start="2024-01-01",
        end="2024-02-01",
        raw_root=raw_root,
        bronze_root=bronze_root,
        config_path="config/dune/dune_metrics.yml",
        granularity="1h",
        overwrite=True,
    )[0]
    manifest = json.loads(Path(first.manifest_path).read_text(encoding="utf-8"))
    assert manifest["bronze_cache_policy_version"] == "dune_bronze_cache_v3_economic_identity_window_append_only"
    assert len(manifest["bronze_fingerprint_hash"]) == 64
    assert manifest["bronze_fingerprint"]["components"]["start"] == "2024-01-01"
    assert manifest["bronze_fingerprint"]["components"]["sql_sha256"]

    second = write_many_dune_bronze(
        [metric],
        start="2024-01-01",
        end="2024-02-01",
        raw_root=raw_root,
        bronze_root=bronze_root,
        config_path="config/dune/dune_metrics.yml",
        granularity="1h",
        reuse_bronze=True,
    )[0]
    assert second.status == "skipped_exists"
    assert second.skipped_reason == "reuse_bronze_window_fingerprint_match"


def test_sprint84e_reuse_bronze_rejects_stale_raw_fingerprint(tmp_path: Path, monkeypatch) -> None:
    metric = "btc_cex_netflow"
    raw_root = tmp_path / "raw"
    bronze_root = tmp_path / "bronze"
    _write_raw(raw_root, metric, _manifest(metric, raw_sha256="b" * 64))

    def fake_to_parquet(self, path, index=False):
        Path(path).write_bytes(self.to_csv(index=index).encode("utf-8"))

    monkeypatch.setattr(pd.DataFrame, "to_parquet", fake_to_parquet)
    write_many_dune_bronze(
        [metric],
        start="2024-01-01",
        end="2024-02-01",
        raw_root=raw_root,
        bronze_root=bronze_root,
        config_path="config/dune/dune_metrics.yml",
        granularity="1h",
        overwrite=True,
    )

    # Same physical Bronze partition, but a changed RAW manifest fingerprint: must not be reused.
    _write_raw(raw_root, metric, _manifest(metric, raw_sha256="c" * 64))
    with pytest.raises(DuneBronzeError, match="Cache Bronze Dune.*fingerprint mismatch"):
        write_many_dune_bronze(
            [metric],
            start="2024-01-01",
            end="2024-02-01",
            raw_root=raw_root,
            bronze_root=bronze_root,
            config_path="config/dune/dune_metrics.yml",
            granularity="1h",
            reuse_bronze=True,
        )
