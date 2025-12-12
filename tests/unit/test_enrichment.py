"""Unit tests for enrichment service."""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, MapType
from datetime import datetime
from src.enrichment import EnrichmentService


@pytest.fixture
def spark():
    return SparkSession.builder.appName("test").master("local[2]").getOrCreate()


def test_enrich_with_user_data(spark):
    """Test user data enrichment."""
    config = {
        'redis': {
            'host': 'localhost',
            'port': 6379
        }
    }
    
    service = EnrichmentService(spark, config)
    
    # Create test events
    data = [
        ("evt_001", "user_001", "page_view", datetime(2024, 1, 1, 10, 0, 0), None),
        ("evt_002", "user_002", "click", datetime(2024, 1, 1, 10, 1, 0), None),
        ("evt_003", "user_999", "purchase", datetime(2024, 1, 1, 10, 2, 0), None),  # Not in lookup
    ]
    
    schema = StructType([
        StructField("event_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("event_ts", TimestampType(), True),
        StructField("metadata", MapType(StringType(), StringType()), True),
    ])
    
    df = spark.createDataFrame(data, schema)
    enriched_df = service.enrich_with_user_data(df)
    
    # Check enrichment
    assert "user_segment" in enriched_df.columns
    assert "user_tier" in enriched_df.columns
    assert "geo_country" in enriched_df.columns
    
    # Check that known users are enriched
    user_001 = enriched_df.filter(col("user_id") == "user_001").first()
    assert user_001["user_segment"] == "premium"


def test_enrich(spark):
    """Test full enrichment pipeline."""
    config = {
        'redis': {
            'host': 'localhost',
            'port': 6379
        }
    }
    
    service = EnrichmentService(spark, config)
    
    data = [
        ("evt_001", "user_001", "sess_001", "page_view", datetime(2024, 1, 1, 10, 0, 0)),
    ]
    
    schema = StructType([
        StructField("event_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("session_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("event_ts", TimestampType(), True),
    ])
    
    df = spark.createDataFrame(data, schema)
    enriched_df = service.enrich(df)
    
    assert "enrichment_ts" in enriched_df.columns
    assert "user_segment" in enriched_df.columns

