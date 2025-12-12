"""Pytest configuration and fixtures."""

import pytest
import os
import tempfile
from pyspark.sql import SparkSession
from src.config import Config


@pytest.fixture(scope="session")
def spark_session():
    """Create Spark session for testing."""
    spark = SparkSession.builder \
        .appName("test-event-analytics") \
        .master("local[2]") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.sql.streaming.checkpointLocation", tempfile.mkdtemp()) \
        .getOrCreate()
    
    yield spark
    
    spark.stop()


@pytest.fixture
def test_config():
    """Create test configuration."""
    config_dict = {
        'kafka': {
            'bootstrap_servers': 'localhost:9092',
            'input_topic': 'test-events',
            'output_topic': 'test-processed',
            'consumer_group': 'test-group'
        },
        'spark': {
            'app_name': 'test-app',
            'checkpoint_location': tempfile.mkdtemp()
        },
        'processing': {
            'watermark_delay': '10 minutes',
            'window_duration': '5 minutes',
            'slide_duration': '1 minute'
        },
        'enrichment': {
            'redis': {
                'host': 'localhost',
                'port': 6379
            }
        },
        'ml': {
            'model_path': './models/test_model.onnx',
            'model_type': 'onnx'
        },
        'sinks': {
            'kafka': {'enabled': False},
            'parquet': {'enabled': True, 'path': tempfile.mkdtemp()},
            'delta': {'enabled': False},
            'clickhouse': {'enabled': False}
        },
        'observability': {
            'metrics': {'enabled': False},
            'logging': {'level': 'DEBUG'},
            'tracing': {'enabled': False}
        }
    }
    return config_dict


@pytest.fixture
def sample_events():
    """Sample event data for testing."""
    return [
        {
            "event_id": "evt_001",
            "user_id": "user_001",
            "session_id": "sess_001",
            "event_type": "page_view",
            "event_ts": "2024-01-01T10:00:00Z",
            "metadata": {"page": "/home"},
            "properties": {"duration": "5"}
        },
        {
            "event_id": "evt_002",
            "user_id": "user_001",
            "session_id": "sess_001",
            "event_type": "click",
            "event_ts": "2024-01-01T10:01:00Z",
            "metadata": {"button": "signup"},
            "properties": {}
        },
        {
            "event_id": "evt_003",
            "user_id": "user_002",
            "session_id": "sess_002",
            "event_type": "purchase",
            "event_ts": "2024-01-01T10:02:00Z",
            "metadata": {"product_id": "prod_123"},
            "properties": {"amount": "99.99"}
        }
    ]

