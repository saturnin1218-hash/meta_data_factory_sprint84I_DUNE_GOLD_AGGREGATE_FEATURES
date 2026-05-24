import json
from pathlib import Path

import pandas as pd
import pytest

from meta_data_factory.sources.bybit import (
    BYBIT_DATASETS,
    fetch_bybit_dataset,
    validate_bybit_bronze,
    write_bybit_bronze,
)


class _Resp:
    status_code = 200
    def __init__(self, payload):
        self._payload = payload
    def json(self):
        return self._payload


class _Session:
    def __init__(self):
        self.calls = []
    def get(self, url, params=None, timeout=None):
        self.calls.append((url, dict(params or {})))
        if url.endswith('/v5/market/funding/history'):
            return _Resp({'retCode': 0, 'result': {'list': [
                {'symbol': 'BTCUSDT', 'fundingRate': '0.0001', 'fundingRateTimestamp': '1704067200000'},
                {'symbol': 'BTCUSDT', 'fundingRate': '0.0002', 'fundingRateTimestamp': '1704096000000'},
            ]}})
        if url.endswith('/v5/market/open-interest'):
            return _Resp({'retCode': 0, 'result': {'list': [
                {'openInterest': '1000', 'timestamp': '1704067200000'},
                {'openInterest': '1100', 'timestamp': '1704070800000'},
            ], 'nextPageCursor': ''}})
        if url.endswith('/v5/market/premium-index-price-kline') or url.endswith('/v5/market/mark-price-kline'):
            return _Resp({'retCode': 0, 'result': {'list': [
                ['1704067200000', '1', '2', '0.5', '1.5'],
                ['1704070800000', '1.5', '2.5', '1.2', '2.0'],
            ]}})
        raise AssertionError(url)


def test_bybit_dataset_registry():
    assert {'open_interest_history', 'funding_history', 'premium_index_kline', 'mark_price_kline'} <= BYBIT_DATASETS


def test_bybit_fetch_and_bronze_roundtrip(tmp_path: Path):
    pytest.importorskip("pyarrow")
    session = _Session()
    raw = fetch_bybit_dataset(
        'premium_index_kline',
        symbol='BTCUSDT',
        start='2024-01-01',
        end='2024-01-02',
        raw_root=tmp_path / 'raw',
        session=session,
        overwrite=True,
    )
    assert raw.row_count == 2
    results = write_bybit_bronze([raw.raw_path], bronze_root=tmp_path / 'bronze', overwrite=True)
    assert results[0].qa_status == 'passed'
    df = pd.read_parquet(results[0].output_path)
    assert {'open', 'high', 'low', 'close', 'source_timestamp', 'available_at'} <= set(df.columns)
    qa = validate_bybit_bronze(df, dataset='premium_index_kline')
    assert qa['status'] == 'passed'
    assert qa['negative_age_count'] == 0


def test_bybit_oi_interval_mapping(tmp_path: Path):
    session = _Session()
    raw = fetch_bybit_dataset(
        'open_interest_history',
        symbol='BTCUSDT',
        start='2024-01-01',
        end='2024-01-02',
        interval='60',
        raw_root=tmp_path / 'raw',
        session=session,
        overwrite=True,
    )
    assert raw.row_count == 2
    assert session.calls[0][1]['intervalTime'] == '1h'
