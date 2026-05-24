import json
from pathlib import Path

import pytest

from meta_data_factory.normalization.global_export import (
    GlobalExportError,
    _candidate_monthly_files,
    _detect_forbidden_gold_alpha_columns,
    _gold70l_manifest_patch,
    _atomic_write_json,
)


def test_70l_gold_prefers_deribit_historical_options_simple_candidate(tmp_path):
    files = _candidate_monthly_files(tmp_path, "BTCUSDT", "1h", "2024-01")
    assert files[0].name == "silver_deribit_options_history_merged_BTCUSDT_1h_2024-01.parquet"
    assert files[1].name == "silver_deribit_merged_BTCUSDT_1h_2024-01.parquet"


def test_70l_detects_alpha_columns_for_clean_gold():
    assert _detect_forbidden_gold_alpha_columns([
        "timestamp",
        "deribit_opt_hist_trade_count",
        "deribit_opt_atm_iv",
        "signal_breakout",
    ]) == ["deribit_opt_atm_iv", "signal_breakout"]


def test_70l_manifest_patch_requires_deribit_history_and_blocks_alpha(tmp_path):
    manifest = tmp_path / "gold.manifest.json"
    _atomic_write_json({
        "columns": ["timestamp", "open", "deribit_opt_hist_trade_count"],
        "source_files": ["x/silver_deribit_options_history_merged_BTCUSDT_1h_2024-01.parquet"],
    }, manifest)
    _gold70l_manifest_patch(manifest, require_deribit_history=True, clean_gold_policy={})
    patched = manifest.read_text(encoding="utf-8")
    assert "gold_global_clean_multisource_v70l" in patched
    assert "alpha_feature_engineering_allowed" in patched

    _atomic_write_json({
        "columns": ["timestamp", "deribit_opt_atm_iv"],
        "source_files": ["x/silver_deribit_options_history_merged_BTCUSDT_1h_2024-01.parquet"],
    }, manifest)
    with pytest.raises(GlobalExportError):
        _gold70l_manifest_patch(manifest, require_deribit_history=True, clean_gold_policy={})

import pandas as pd
from meta_data_factory.normalization.global_export import _gold_temporal_contract_qa


def test_70m4_gold_temporal_contract_accepts_utc_and_causal_available_at():
    df = pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-01-01 00:59:59.999Z"]),
        "decision_timestamp": pd.to_datetime(["2024-01-01 00:59:59.999Z"]),
        "feature_available_at": pd.to_datetime(["2024-01-01 00:59:59.999Z"]),
        "macro_cpiaucsl_effective_available_at": pd.to_datetime(["2023-12-13 00:00:00Z"]),
        "deribit_opt_hist_available_at": pd.to_datetime(["2024-01-01 01:00:00Z"]),
        "deribit_opt_hist_merge_available_at": pd.to_datetime(["2024-01-01 00:59:59.999Z"]),
    })
    qa = _gold_temporal_contract_qa(df)
    assert qa["status"] == "passed"
    assert qa["timestamp_decision_mismatch_count"] == 0
    assert "deribit_opt_hist_available_at" in qa["availability_exempt_columns"]


def test_70m4_gold_temporal_contract_rejects_naive_datetime():
    df = pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-01-01 00:59:59.999"]),
        "decision_timestamp": pd.to_datetime(["2024-01-01 00:59:59.999Z"]),
    })
    with pytest.raises(GlobalExportError, match="timezone-aware UTC"):
        _gold_temporal_contract_qa(df)


def test_70m4_gold_temporal_contract_rejects_future_available_at():
    df = pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-01-01 00:59:59.999Z"]),
        "decision_timestamp": pd.to_datetime(["2024-01-01 00:59:59.999Z"]),
        "feature_available_at": pd.to_datetime(["2024-01-01 01:00:00Z"]),
    })
    with pytest.raises(GlobalExportError, match="dépassent decision_timestamp"):
        _gold_temporal_contract_qa(df)

from meta_data_factory.normalization.global_export import export_clean_multisource_gold, _gold_governance_contract_qa
from meta_data_factory.normalization.silver_merge import SilverMergeEngine


def test_70m5_gold_governance_contract_rejects_unregistered_columns():
    audit = {
        "strict_pass": True,
        "registry_version": "feature_governance_v70m5_gold_locked",
        "unregistered_columns_count": 1,
        "source_group_summary": {},
    }
    with pytest.raises(GlobalExportError, match="unregistered_columns_count=1"):
        _gold_governance_contract_qa(audit)


def test_70m5_gold_anti_leakage_e2e_future_revision_never_contaminates_prerelease_row(tmp_path):
    pytest.importorskip("pyarrow")
    symbol = "BTCUSDT"
    interval = "1h"
    silver_root = tmp_path / "silver"
    gold_root = tmp_path / "gold"
    silver_dir = silver_root / symbol / interval / "2024" / "01"
    silver_dir.mkdir(parents=True, exist_ok=True)

    base = pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-01-02 00:59:59.999Z", "2024-01-06 00:59:59.999Z"]),
        "symbol": [symbol, symbol],
        "open": [42000.0, 43000.0],
        "high": [42100.0, 43100.0],
        "low": [41900.0, 42900.0],
        "close": [42050.0, 43050.0],
        "volume": [10.0, 12.0],
        "decision_timestamp": pd.to_datetime(["2024-01-02 00:59:59.999Z", "2024-01-06 00:59:59.999Z"]),
        "binance_bar_open_time": pd.to_datetime(["2024-01-02 00:00:00Z", "2024-01-06 00:00:00Z"]),
        "bar_close_time": pd.to_datetime(["2024-01-02 00:59:59.999Z", "2024-01-06 00:59:59.999Z"]),
        "feature_available_at": pd.to_datetime(["2024-01-02 00:59:59.999Z", "2024-01-06 00:59:59.999Z"]),
    })
    macro = pd.DataFrame({
        "timestamp": [pd.Timestamp("2023-12-01", tz="UTC"), pd.Timestamp("2023-12-01", tz="UTC")],
        "series_id": ["CPIAUCSL", "CPIAUCSL"],
        "value": [100.0, 999.0],
        "published_at": [pd.Timestamp("2024-01-01", tz="UTC"), pd.Timestamp("2024-01-05", tz="UTC")],
        "available_at": [pd.Timestamp("2024-01-01", tz="UTC"), pd.Timestamp("2024-01-05", tz="UTC")],
        "vintage_date": [pd.Timestamp("2024-01-01", tz="UTC"), pd.Timestamp("2024-01-05", tz="UTC")],
        "revision_index": [0, 1],
        "is_initial_release": [True, False],
        "is_revision": [False, True],
        "availability_policy": ["ALFRED_VINTAGE_DATE", "ALFRED_VINTAGE_DATE"],
        "availability_quality": ["official_vintage", "official_vintage"],
        "revision_policy": ["historical_vintages", "historical_vintages"],
        "source": ["ALFRED", "ALFRED"],
        "_macro_dataset": ["macroALFRED", "macroALFRED"],
    })

    merged, _ = SilverMergeEngine(bronze_root=tmp_path / "bronze", silver_root=silver_root)._merge_macro_fred_causal(
        base,
        macro,
        tolerance="370D",
        pit_as_of=None,
        publication_lag="0s",
    )
    silver_path = silver_dir / f"silver_merged_{symbol}_{interval}_2024-01.parquet"
    merged.to_parquet(silver_path, index=False)

    result = export_clean_multisource_gold(
        symbol=symbol,
        interval=interval,
        start="2024-01-01",
        end="2024-01-08",
        silver_root=silver_root,
        gold_root=gold_root,
        overwrite=True,
        enforce_feature_registry=True,
        fail_on_unregistered_feature=True,
        fail_on_non_pit_source=True,
    )
    gold = pd.read_parquet(result.output_path)
    gold = gold.sort_values("timestamp", kind="stable").reset_index(drop=True)

    assert gold.loc[0, "macro_cpiaucsl_value"] == 100.0
    assert gold.loc[0, "macro_cpiaucsl_is_revision"] is False or gold.loc[0, "macro_cpiaucsl_is_revision"] == False
    assert gold.loc[0, "macro_cpiaucsl_effective_available_at"] <= gold.loc[0, "decision_timestamp"]
    assert gold.loc[1, "macro_cpiaucsl_value"] == 999.0
    assert gold.loc[1, "macro_cpiaucsl_is_revision"] is True or gold.loc[1, "macro_cpiaucsl_is_revision"] == True

    manifest = json.loads(Path(result.manifest_path).read_text(encoding="utf-8"))
    assert manifest["gold_governance_contract"]["status"] == "passed"
    assert manifest["feature_registry_audit"]["unregistered_columns_count"] == 0
    assert manifest["gold_temporal_contract"]["status"] == "passed"
