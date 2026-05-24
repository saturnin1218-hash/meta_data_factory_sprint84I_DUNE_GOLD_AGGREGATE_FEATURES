import json
from pathlib import Path

import pandas as pd

from meta_data_factory.sources.dia_top_venues import (
    build_dia_chartpoints_url,
    normalize_raw_snapshots,
    write_top_venues_bronze,
)
from meta_data_factory.sources.dia_top_venues.features import add_cross_exchange_features


def test_sprint72e1_dia_chartpoints_url_builder():
    url = build_dia_chartpoints_url(filter_name="MEDIR120", exchange="Binance", symbol="BTC")
    assert url.endswith("/chartPoints/MEDIR120/Binance/BTC")


def test_sprint72e1_normalizes_historical_chartpoints_to_bronze_rows(tmp_path: Path):
    raw = tmp_path / "data_raw" / "dia_top_venues" / "BTCUSDT" / "2024-01-01_2024-01-08" / "dia_chartpoints" / "binance" / "MEDIR120_1.json"
    raw.parent.mkdir(parents=True)
    raw.write_text(json.dumps({
        "source": "DIA",
        "endpoint": "chartPoints",
        "source_group_hint": "top_venue",
        "venue": "binance",
        "dia_exchange": "Binance",
        "filter": "MEDIR120",
        "symbol": "BTCUSDT",
        "dia_symbol": "BTC",
        "start": "2024-01-01T00:00:00+00:00",
        "end": "2024-01-08T00:00:00+00:00",
        "fetch_timestamp": "2026-05-19T00:00:00+00:00",
        "available_at": "2026-05-19T00:00:00+00:00",
        "error": None,
        "payload_hash": "hist_hash",
        "payload": [
            {"time": "2023-12-31T23:00:00+00:00", "value": 41000},
            {"time": "2024-01-01T01:00:00+00:00", "value": 42000},
            {"time": "2024-01-01T02:00:00+00:00", "value": 42100},
            {"time": "2024-01-08T00:00:00+00:00", "value": 43000},
        ],
    }), encoding="utf-8")
    rows = normalize_raw_snapshots(raw)
    assert len(rows) == 4
    assert rows[0]["source_group"] == "top_venue"
    assert rows[0]["venue"] == "binance"
    assert rows[0]["asset"] == "BTCUSDT"
    assert rows[1]["available_at"] == pd.Timestamp("2024-01-01T01:00:00Z")
    assert rows[0]["in_requested_window"] is False
    assert rows[1]["in_requested_window"] is True
    manifest = write_top_venues_bronze(raw_root=tmp_path / "data_raw", bronze_root=tmp_path / "data_bronze", symbol="BTCUSDT")
    assert manifest["row_count"] == 4
    assert manifest["schema_version"] == "dia_top_venues_bronze_v72e3"


def test_sprint72e1_historical_chartpoints_merge_pit_safe():
    gold = pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-01-01 01:00Z", "2024-01-01 02:00Z"]),
        "decision_timestamp": pd.to_datetime(["2024-01-01 01:00Z", "2024-01-01 02:00Z"]),
    })
    bronze = pd.DataFrame({
        "source_group": ["top_venue", "top_venue", "top_venue"],
        "venue": ["binance", "bybit", "binance"],
        "asset": ["BTCUSDT", "BTCUSDT", "BTCUSDT"],
        "mid": [100.0, 101.0, 110.0],
        "available_at": pd.to_datetime(["2024-01-01 00:59Z", "2024-01-01 00:59Z", "2024-01-01 02:01Z"]),
    })
    out, meta = add_cross_exchange_features(gold, bronze, symbol="BTCUSDT")
    assert meta["venues_used"] == ["binance", "bybit"]
    assert out.loc[1, "feature_global_mid_price"] == 100.5


def test_sprint72e2_normalizes_documented_dia_datapoints_shape(tmp_path: Path):
    raw = tmp_path / "data_raw" / "dia_top_venues" / "BTCUSDT" / "2024-01-01_2024-01-08" / "dia_chartpoints" / "binance" / "MA120_1.json"
    raw.parent.mkdir(parents=True)
    raw.write_text(json.dumps({
        "source": "DIA",
        "endpoint": "chartPoints",
        "venue": "binance",
        "dia_exchange": "Binance",
        "filter": "MA120",
        "symbol": "BTCUSDT",
        "dia_symbol": "BTC",
        "start": "2024-01-01T00:00:00+00:00",
        "end": "2024-01-08T00:00:00+00:00",
        "fetch_timestamp": "2026-05-19T00:00:00+00:00",
        "error": None,
        "payload_hash": "documented_hash",
        "payload": {
            "DataPoints": [{
                "Series": [{
                    "name": "filters",
                    "columns": ["time", "exchange", "filter", "symbol", "value"],
                    "values": [
                        ["2024-01-01T01:00:00Z", "Binance", "MA120", "BTC", 42000.0],
                        ["2024-01-01T02:00:00Z", "Binance", "MA120", "BTC", 42100.0],
                    ],
                }],
                "Messages": None,
            }]
        },
    }), encoding="utf-8")
    rows = normalize_raw_snapshots(raw)
    assert len(rows) == 2
    assert rows[0]["dia_filter"] == "MA120"
    assert rows[0]["price"] == 42000.0
    manifest = write_top_venues_bronze(raw_root=tmp_path / "data_raw", bronze_root=tmp_path / "data_bronze", symbol="BTCUSDT")
    assert manifest["row_count"] == 2
