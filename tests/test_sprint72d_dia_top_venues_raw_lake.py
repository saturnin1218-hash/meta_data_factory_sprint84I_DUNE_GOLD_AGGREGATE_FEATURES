import json
from pathlib import Path

import pandas as pd

from meta_data_factory.sources.dia_top_venues import (
    build_dia_asset_quotation_url,
    build_top_venue_url,
    normalize_raw_snapshot,
    write_top_venues_bronze,
)


def test_sprint72d_url_builders_are_deterministic():
    assert build_top_venue_url("binance", "BTCUSDT", kind="bookTicker").endswith("/ticker/bookTicker?symbol=BTCUSDT")
    assert "bybit.com" in build_top_venue_url("bybit", "BTCUSDT")
    assert "BTC-USDT" in build_top_venue_url("okx", "BTCUSDT")
    assert "BTC-USDT" in build_top_venue_url("coinbase", "BTCUSDT")
    assert build_dia_asset_quotation_url("ethereum:0xabc").endswith("/assetQuotation/ethereum/0xabc")


def test_sprint72d_normalizes_top_venue_raw_without_features(tmp_path: Path):
    raw = tmp_path / "data_raw" / "dia_top_venues" / "BTCUSDT" / "2024-01-01" / "venues" / "binance" / "bookTicker_1.json"
    raw.parent.mkdir(parents=True)
    payload = {
        "source": "top_venue",
        "venue": "binance",
        "kind": "bookTicker",
        "symbol": "BTCUSDT",
        "fetch_timestamp": "2024-01-01T00:00:00+00:00",
        "available_at": "2024-01-01T00:00:01+00:00",
        "error": None,
        "payload_hash": "abc",
        "payload": {"symbol": "BTCUSDT", "bidPrice": "42000", "askPrice": "42002", "bidQty": "1.5", "askQty": "2.5"},
    }
    raw.write_text(json.dumps(payload), encoding="utf-8")
    row = normalize_raw_snapshot(raw)
    assert row is not None
    assert row["source_group"] == "top_venue"
    assert row["venue"] == "binance"
    assert row["mid"] == 42001.0
    assert row["spread"] == 2.0
    assert not any(k.startswith("feature_") for k in row)


def test_sprint72d_bronze_manifest_raw_only(tmp_path: Path):
    raw = tmp_path / "data_raw" / "dia_top_venues" / "BTCUSDT" / "2024-01-01" / "dia" / "ethereum" / "assetQuotation_1.json"
    raw.parent.mkdir(parents=True)
    raw.write_text(json.dumps({
        "source": "DIA",
        "endpoint": "assetQuotation",
        "asset_spec": "ethereum:0xabc",
        "blockchain": "ethereum",
        "asset": "0xabc",
        "quote": "USD",
        "fetch_timestamp": "2024-01-01T00:00:00+00:00",
        "available_at": "2024-01-01T00:00:01+00:00",
        "error": None,
        "payload_hash": "diahash",
        "payload": {"Price": 1.0, "Volume": 1000, "Time": "2024-01-01T00:00:00+00:00"},
    }), encoding="utf-8")
    manifest = write_top_venues_bronze(raw_root=tmp_path / "data_raw", bronze_root=tmp_path / "data_bronze", symbol="BTCUSDT")
    assert manifest["schema_version"] == "dia_top_venues_bronze_v72e3"
    assert manifest["row_count"] == 1
    assert manifest["qa"]["feature_engineering_allowed"] is False
    assert "dia" in manifest["sources"]
