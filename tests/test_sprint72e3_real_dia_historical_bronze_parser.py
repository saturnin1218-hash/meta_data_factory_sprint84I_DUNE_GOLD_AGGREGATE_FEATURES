import json
from pathlib import Path

import pandas as pd

from meta_data_factory.sources.dia_top_venues import normalize_raw_snapshots, write_top_venues_bronze


def _write_chart_file(root: Path, filter_name: str, payload_hash: str):
    raw = root / "data_raw" / "dia_top_venues" / "BTCUSDT" / "2024-01-01_2024-01-08" / "dia_chartpoints" / "binance" / f"{filter_name}_1.json"
    raw.parent.mkdir(parents=True, exist_ok=True)
    raw.write_text(json.dumps({
        "source": "DIA",
        "endpoint": "chartPoints",
        "venue": "binance",
        "dia_exchange": "Binance",
        "filter": filter_name,
        "symbol": "BTCUSDT",
        "dia_symbol": "BTC",
        "start": "2024-01-01T00:00:00+00:00",
        "end": "2024-01-08T00:00:00+00:00",
        "fetch_timestamp": "2026-05-19T00:00:00+00:00",
        "error": None,
        "payload_hash": payload_hash,
        "payload": {
            "DataPoints": [{
                "Series": [{
                    "name": "filters",
                    "columns": ["time", "exchange", "filter", "symbol", "value"],
                    "values": [
                        ["2024-01-01T01:00:00Z", "Binance", filter_name, "BTC", 42000.0],
                        ["2024-01-01T02:00:00Z", "Binance", filter_name, "BTC", 42100.0],
                    ],
                }],
                "Messages": None,
            }]
        },
    }), encoding="utf-8")
    return raw


def test_sprint72e3_bronze_keeps_real_dia_chartpoints_and_alias_columns(tmp_path: Path):
    f1 = _write_chart_file(tmp_path, "MA120", "hash_ma")
    f2 = _write_chart_file(tmp_path, "VOL120", "hash_vol")
    rows = normalize_raw_snapshots(f1)
    assert len(rows) == 2
    assert rows[0]["filter"] == "MA120"
    assert rows[0]["value"] == 42000.0
    manifest = write_top_venues_bronze(raw_root=tmp_path / "data_raw", bronze_root=tmp_path / "data_bronze", symbol="BTCUSDT")
    assert manifest["schema_version"] == "dia_top_venues_bronze_v72e3"
    assert manifest["row_count"] == 4
    out = Path(manifest["output_path"])
    df = pd.read_parquet(out) if out.suffix == ".parquet" else pd.read_csv(out)
    assert {"filter", "value", "dia_filter", "dia_exchange", "in_requested_window"}.issubset(df.columns)
    assert set(df["filter"].dropna()) == {"MA120", "VOL120"}
    df["available_at"] = pd.to_datetime(df["available_at"], utc=True, errors="coerce")
    assert df["available_at"].dt.tz is not None
