"""Unit tests for event validators."""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, MapType
from datetime import datetime
from src.validators import EventValidator


@pytest.fixture
def spark():
    return SparkSession.builder.appName("test").master("local[2]").getOrCreate()


def test_clean_and_validate(spark):
    """Test event cleaning and validation."""
    validator = EventValidator()
    
    # Create test data with some invalid records
    data = [
        ("evt_001", "user_001", "page_view", datetime(2024, 1, 1, 10, 0, 0), None),
        ("evt_002", None, "click", datetime(2024, 1, 1, 10, 1, 0), None),  # Invalid: null user_id
        ("  evt_003  ", "user_002", "purchase", datetime(2024, 1, 1, 10, 2, 0), None),  # Has whitespace
        ("", "user_003", "signup", datetime(2024, 1, 1, 10, 3, 0), None),  # Invalid: empty event_id
    ]
    
    schema = StructType([
        StructField("event_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("event_ts", TimestampType(), True),
        StructField("metadata", MapType(StringType(), StringType()), True),
    ])
    
    df = spark.createDataFrame(data, schema)
    cleaned_df = validator.clean_and_validate(df)
    
    # Should have 2 valid records (evt_001 and evt_003 after trimming)
    assert cleaned_df.count() == 2
    assert cleaned_df.filter(col("event_id") == "evt_001").count() == 1
    assert cleaned_df.filter(col("event_id") == "evt_003").count() == 1


def test_filter_malformed(spark):
    """Test filtering malformed events."""
    validator = EventValidator()
    
    data = [
        ("evt_001", "user_001", "page_view", datetime(2024, 1, 1, 10, 0, 0)),
        (None, "user_002", "click", datetime(2024, 1, 1, 10, 1, 0)),  # Invalid
        ("evt_003", None, "purchase", datetime(2024, 1, 1, 10, 2, 0)),  # Invalid
    ]
    
    schema = StructType([
        StructField("event_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("event_ts", TimestampType(), True),
    ])
    
    df = spark.createDataFrame(data, schema)
    filtered_df = validator.filter_malformed(df)
    
    # Should have only 1 valid record
    assert filtered_df.count() == 1


def test_add_quality_metrics(spark):
    """Test adding quality metrics."""
    validator = EventValidator()
    
    data = [
        ("evt_001", "user_001", "page_view", datetime(2024, 1, 1, 10, 0, 0)),
        ("evt_002", None, "click", datetime(2024, 1, 1, 10, 1, 0)),  # Invalid
    ]
    
    schema = StructType([
        StructField("event_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("event_ts", TimestampType(), True),
    ])
    
    df = spark.createDataFrame(data, schema)
    df_with_metrics = validator.add_quality_metrics(df)
    
    # Check quality scores
    scores = df_with_metrics.select("quality_score").collect()
    assert scores[0][0] == 1.0  # Valid event
    assert scores[1][0] == 0.0  # Invalid event

