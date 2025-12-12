"""Windowed and stateful aggregations."""

from pyspark.sql import DataFrame, Window
from pyspark.sql.functions import (
    col, count, sum as spark_sum, avg, max as spark_max,
    min as spark_min, window, expr, current_timestamp,
    collect_list, first, last, approx_count_distinct, lit
)
from pyspark.sql.streaming import StreamingQuery
from typing import Dict, Any
import logging

logger = logging.getLogger(__name__)


class AggregationService:
    """Service for windowed and stateful aggregations."""
    
    def __init__(self, config: Dict[str, Any]):
        """Initialize aggregation service."""
        self.config = config
        self.window_duration = config.get('window_duration', '5 minutes')
        self.slide_duration = config.get('slide_duration', '1 minute')
        self.watermark_delay = config.get('watermark_delay', '10 minutes')
    
    def tumbling_window_aggregations(self, df: DataFrame) -> DataFrame:
        """
        Tumbling window aggregations (non-overlapping windows).
        Aggregates events by user_id and time window.
        """
        logger.info("Computing tumbling window aggregations")
        
        windowed_df = df.withWatermark("event_ts", self.watermark_delay)
        
        # Tumbling window: 5 minutes
        tumbling_window = window(
            col("event_ts"),
            self.window_duration
        ).alias("window")
        
        aggregated = windowed_df.groupBy(
            col("user_id"),
            tumbling_window
        ).agg(
            count("*").alias("event_count"),
            approx_count_distinct("event_type").alias("unique_event_types"),
            count("session_id").alias("session_count"),
            first("user_segment").alias("user_segment"),
            first("geo_country").alias("geo_country"),
        ).withColumn(
            "aggregation_type", lit("tumbling")
        ).withColumn(
            "aggregation_ts", current_timestamp()
        )
        
        return aggregated
    
    def sliding_window_aggregations(self, df: DataFrame) -> DataFrame:
        """
        Sliding window aggregations (overlapping windows).
        Aggregates events with 1-minute slide over 5-minute windows.
        """
        logger.info("Computing sliding window aggregations")
        
        windowed_df = df.withWatermark("event_ts", self.watermark_delay)
        
        # Sliding window: 5 minutes, slide 1 minute
        sliding_window = window(
            col("event_ts"),
            self.window_duration,
            self.slide_duration
        ).alias("window")
        
        aggregated = windowed_df.groupBy(
            col("user_id"),
            sliding_window
        ).agg(
            count("*").alias("event_count"),
            approx_count_distinct("event_type").alias("unique_event_types"),
            count("session_id").alias("session_count"),
            first("user_segment").alias("user_segment"),
        ).withColumn(
            "aggregation_type", lit("sliding")
        ).withColumn(
            "aggregation_ts", current_timestamp()
        )
        
        return aggregated
    
    def session_aggregations(self, df: DataFrame) -> DataFrame:
        """
        Session-level aggregations using stateful processing.
        Groups events by session_id and computes session metrics.
        """
        logger.info("Computing session aggregations")
        
        windowed_df = df.withWatermark("event_ts", self.watermark_delay)
        
        # Session window (events with same session_id within timeout)
        session_window = expr(
            f"session_window(event_ts, '{self.window_duration}')"
        ).alias("session_window")
        
        aggregated = windowed_df.groupBy(
            col("user_id"),
            col("session_id"),
            session_window
        ).agg(
            count("*").alias("session_event_count"),
            min("event_ts").alias("session_start_ts"),
            max("event_ts").alias("session_end_ts"),
            collect_list("event_type").alias("event_sequence"),
            first("user_segment").alias("user_segment"),
            first("geo_country").alias("geo_country"),
        ).withColumn(
            "aggregation_type", lit("session")
        ).withColumn(
            "aggregation_ts", current_timestamp()
        )
        
        return aggregated
    
    def user_state_aggregations(self, df: DataFrame) -> DataFrame:
        """
        User-level stateful aggregations.
        Maintains state per user_id across micro-batches.
        """
        logger.info("Computing user state aggregations")
        
        windowed_df = df.withWatermark("event_ts", self.watermark_delay)
        
        # User-level aggregations with state
        aggregated = windowed_df.groupBy(
            col("user_id"),
            window(col("event_ts"), self.window_duration)
        ).agg(
            count("*").alias("total_events"),
            approx_count_distinct("session_id").alias("total_sessions"),
            approx_count_distinct("event_type").alias("unique_events"),
            count("event_type").alias("event_type_count"),
        ).withColumn(
            "aggregation_type", lit("user_state")
        ).withColumn(
            "aggregation_ts", current_timestamp()
        )
        
        return aggregated

