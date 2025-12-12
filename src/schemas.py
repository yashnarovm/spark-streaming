"""Event schemas and data structures."""

from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, 
    DoubleType, TimestampType, MapType, IntegerType
)
from typing import Dict, Any
import json


# Input event schema
EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), nullable=False),
    StructField("user_id", StringType(), nullable=False),
    StructField("session_id", StringType(), nullable=True),
    StructField("event_type", StringType(), nullable=False),
    StructField("event_ts", TimestampType(), nullable=False),
    StructField("metadata", MapType(StringType(), StringType()), nullable=True),
    StructField("properties", MapType(StringType(), StringType()), nullable=True),
])

# Enriched event schema (after lookup)
ENRICHED_EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), nullable=False),
    StructField("user_id", StringType(), nullable=False),
    StructField("session_id", StringType(), nullable=True),
    StructField("event_type", StringType(), nullable=False),
    StructField("event_ts", TimestampType(), nullable=False),
    StructField("metadata", MapType(StringType(), StringType()), nullable=True),
    StructField("properties", MapType(StringType(), StringType()), nullable=True),
    StructField("user_segment", StringType(), nullable=True),
    StructField("user_tier", StringType(), nullable=True),
    StructField("geo_country", StringType(), nullable=True),
    StructField("device_type", StringType(), nullable=True),
])

# Processed event schema (after ML inference)
PROCESSED_EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), nullable=False),
    StructField("user_id", StringType(), nullable=False),
    StructField("session_id", StringType(), nullable=True),
    StructField("event_type", StringType(), nullable=False),
    StructField("event_ts", TimestampType(), nullable=False),
    StructField("processing_ts", TimestampType(), nullable=False),
    StructField("metadata", MapType(StringType(), StringType()), nullable=True),
    StructField("properties", MapType(StringType(), StringType()), nullable=True),
    StructField("user_segment", StringType(), nullable=True),
    StructField("user_tier", StringType(), nullable=True),
    StructField("geo_country", StringType(), nullable=True),
    StructField("device_type", StringType(), nullable=True),
    StructField("ml_score", DoubleType(), nullable=True),
    StructField("ml_prediction", StringType(), nullable=True),
    StructField("ml_model_version", StringType(), nullable=True),
])


def parse_event(json_str: str) -> Dict[str, Any]:
    """Parse JSON event string to dictionary."""
    try:
        return json.loads(json_str)
    except json.JSONDecodeError as e:
        raise ValueError(f"Invalid JSON: {e}")


def validate_event(event: Dict[str, Any]) -> bool:
    """Validate event structure."""
    required_fields = ['event_id', 'user_id', 'event_type', 'event_ts']
    return all(field in event for field in required_fields)

