import pandas as pd

from meta_data_factory.normalization.silver_merge import SilverMergeEngine


def test_silver_funding_drops_fully_null_mark_price(monkeypatch, tmp_path):
    engine = SilverMergeEngine(bronze_root=tmp_path / "bronze", silver_root=tmp_path / "silver")
    df = pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-01-01T00:00:00Z", "2024-01-01T08:00:00Z"]),
        "symbol": ["BTCUSDT", "BTCUSDT"],
        "funding_rate": [0.0001, 0.0002],
        "mark_price": [pd.NA, pd.NA],
    })
    monkeypatch.setattr(engine, "_load_partitioned_dataset", lambda *args, **kwargs: df)

    out = engine._load_optional_funding(
        "BTCUSDT",
        "2024-01",
        pd.Timestamp("2024-01-01", tz="UTC"),
        pd.Timestamp("2024-01-02", tz="UTC"),
    )

    assert "funding_rate" in out.columns
    assert "mark_price" not in out.columns


def test_silver_funding_preserves_non_null_mark_price(monkeypatch, tmp_path):
    engine = SilverMergeEngine(bronze_root=tmp_path / "bronze", silver_root=tmp_path / "silver")
    df = pd.DataFrame({
        "timestamp": pd.to_datetime(["2024-01-01T00:00:00Z", "2024-01-01T08:00:00Z"]),
        "symbol": ["BTCUSDT", "BTCUSDT"],
        "funding_rate": [0.0001, 0.0002],
        "mark_price": [42000.0, pd.NA],
    })
    monkeypatch.setattr(engine, "_load_partitioned_dataset", lambda *args, **kwargs: df)

    out = engine._load_optional_funding(
        "BTCUSDT",
        "2024-01",
        pd.Timestamp("2024-01-01", tz="UTC"),
        pd.Timestamp("2024-01-02", tz="UTC"),
    )

    assert "funding_rate" in out.columns
    assert "mark_price" in out.columns
    assert out["mark_price"].notna().sum() == 1
