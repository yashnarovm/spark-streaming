"""Event validation and cleaning functions."""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, isnan, isnull, trim, length, 
    regexp_replace, current_timestamp, lit
)
from typing import Optional
import logging

logger = logging.getLogger(__name__)


class EventValidator:
    """Validates and cleans event data."""
    
    @staticmethod
    def clean_and_validate(df: DataFrame) -> DataFrame:
        """
        Clean and validate events:
        - Remove null/empty required fields
        - Trim strings
        - Remove malformed data
        - Add validation flags
        """
        logger.info("Starting event validation and cleaning")
        
        # Remove events with null required fields
        df_cleaned = df.filter(
            col("event_id").isNotNull() &
            col("user_id").isNotNull() &
            col("event_type").isNotNull() &
            col("event_ts").isNotNull()
        )
        
        # Trim string fields
        df_cleaned = df_cleaned.withColumn(
            "event_id", trim(col("event_id"))
        ).withColumn(
            "user_id", trim(col("user_id"))
        ).withColumn(
            "event_type", trim(col("event_type"))
        )
        
        # Remove empty strings
        df_cleaned = df_cleaned.filter(
            (length(col("event_id")) > 0) &
            (length(col("user_id")) > 0) &
            (length(col("event_type")) > 0)
        )
        
        # Validate event_type (remove invalid characters)
        df_cleaned = df_cleaned.withColumn(
            "event_type",
            regexp_replace(col("event_type"), "[^a-zA-Z0-9_-]", "")
        ).filter(length(col("event_type")) > 0)
        
        # Add validation timestamp
        df_cleaned = df_cleaned.withColumn(
            "validation_ts", current_timestamp()
        )
        
        # Count cleaned events
        logger.info(f"Events after cleaning: {df_cleaned.count()}")
        
        return df_cleaned
    
    @staticmethod
    def filter_malformed(df: DataFrame) -> DataFrame:
        """Filter out malformed events."""
        return df.filter(
            col("event_id").isNotNull() &
            col("user_id").isNotNull() &
            col("event_type").isNotNull() &
            col("event_ts").isNotNull()
        )
    
    @staticmethod
    def add_quality_metrics(df: DataFrame) -> DataFrame:
        """Add data quality metrics to events."""
        return df.withColumn(
            "quality_score",
            when(
                col("event_id").isNotNull() &
                col("user_id").isNotNull() &
                col("event_type").isNotNull() &
                col("event_ts").isNotNull(),
                lit(1.0)
            ).otherwise(lit(0.0))
        )

