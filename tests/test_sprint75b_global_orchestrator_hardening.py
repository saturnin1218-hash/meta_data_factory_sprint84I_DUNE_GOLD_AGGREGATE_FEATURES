from __future__ import annotations

import json

import pytest

import meta_data_factory.cli as cli
from meta_data_factory.cli import (
    _global_orchestrator_stage_guard,
    _memory_stage_delta_guard,
    build_parser,
)


def _touch_global_artifact(root):
    path = root / "BTCUSDT" / "1h" / "2024" / "01" / "silver_merged_BTCUSDT_1h_2024-01_bybit.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"not-a-real-parquet-schema-is-monkeypatched")
    return path


def test_sprint75b_parser_hardening_defaults():
    parser = build_parser()
    args = parser.parse_args([
        "global-cross-exchange-e2e",
        "--symbol", "BTCUSDT",
        "--interval", "1h",
        "--start", "2024-01-01",
        "--end", "2024-02-01",
    ])
    assert args.stage == "all"
    assert args.global_guard_mode == "strict"
    assert args.allow_degraded_gold is False
    assert args.disable_global_hardening is False
    assert args.global_manifest_root == "manifests/global_cross_exchange"


def test_sprint75b_column_guard_blocks_join_collisions(tmp_path, monkeypatch):
    _touch_global_artifact(tmp_path)
    monkeypatch.setattr(cli, "_read_parquet_columns", lambda path: ["timestamp", "close", "bybit_open_interest", "mark_price_x"])
    with pytest.raises(RuntimeError) as exc:
        _global_orchestrator_stage_guard(
            stage="bybit",
            root=tmp_path,
            symbol="BTCUSDT",
            interval="1h",
            date_tokens=["2024-01"],
            suffix="bybit",
            strict=True,
        )
    assert "global_column_contract_violation" in str(exc.value)


def test_sprint75b_column_guard_audit_mode_reports_without_raising(tmp_path, monkeypatch):
    _touch_global_artifact(tmp_path)
    monkeypatch.setattr(cli, "_read_parquet_columns", lambda path: ["timestamp", "close", "open_interest"])
    result = _global_orchestrator_stage_guard(
        stage="bybit",
        root=tmp_path,
        symbol="BTCUSDT",
        interval="1h",
        date_tokens=["2024-01"],
        suffix="bybit",
        strict=False,
    )
    assert result["errors"]
    assert result["errors"][0]["error_type"] == "global_column_contract_violation"


def test_sprint75b_memory_guard_blocks_large_delta():
    with pytest.raises(RuntimeError) as exc:
        _memory_stage_delta_guard("okx", 100.0, 151.0, 50.0, strict=True)
    payload = json.loads(str(exc.value))["Sprint75BMemoryGuardError"]
    assert payload["stage"] == "okx"
    assert payload["rss_delta_mb"] == 51.0
