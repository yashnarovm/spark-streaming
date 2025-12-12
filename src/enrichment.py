"""Data enrichment via lookup tables and external sources."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col, broadcast, when, lit, coalesce, 
    udf, current_timestamp
)
from typing import Dict, Any, Optional
import logging
import redis
from functools import lru_cache

logger = logging.getLogger(__name__)


class EnrichmentService:
    """Service for enriching events with lookup data."""
    
    def __init__(self, spark: SparkSession, config: Dict[str, Any]):
        """Initialize enrichment service."""
        self.spark = spark
        self.config = config
        self.redis_client = None
        self._init_redis()
        self._load_lookup_tables()
    
    def _init_redis(self):
        """Initialize Redis connection for caching."""
        redis_config = self.config.get('redis', {})
        try:
            self.redis_client = redis.Redis(
                host=redis_config.get('host', 'localhost'),
                port=redis_config.get('port', 6379),
                db=redis_config.get('db', 0),
                decode_responses=True,
                socket_connect_timeout=5
            )
            # Test connection
            self.redis_client.ping()
            logger.info("Redis connection established")
        except Exception as e:
            logger.warning(f"Redis connection failed: {e}. Continuing without cache.")
            self.redis_client = None
    
    def _load_lookup_tables(self):
        """Load static lookup tables into memory."""
        # User segments lookup (example - in production, load from database)
        self.user_segments = self.spark.createDataFrame([
            ("user_001", "premium", "tier_1", "US", "mobile"),
            ("user_002", "standard", "tier_2", "CA", "desktop"),
            ("user_003", "premium", "tier_1", "UK", "mobile"),
        ], ["user_id", "user_segment", "user_tier", "geo_country", "device_type"])
        
        logger.info("Lookup tables loaded")
    
    def enrich_with_user_data(self, df: DataFrame) -> DataFrame:
        """
        Enrich events with user profile data using broadcast join.
        Falls back to Redis cache if available.
        """
        logger.info("Enriching events with user data")
        
        # Broadcast join with lookup table
        enriched_df = df.join(
            broadcast(self.user_segments),
            on="user_id",
            how="left"
        )
        
        # If Redis is available, use it for missing values
        if self.redis_client:
            enriched_df = self._enrich_from_redis(enriched_df)
        
        return enriched_df
    
    def _enrich_from_redis(self, df: DataFrame) -> DataFrame:
        """Enrich missing values from Redis cache."""
        @udf(returnType="string")
        def get_from_redis(user_id: str, field: str) -> Optional[str]:
            """UDF to fetch from Redis."""
            if not user_id or not self.redis_client:
                return None
            try:
                key = f"user:{user_id}:{field}"
                value = self.redis_client.get(key)
                return value
            except Exception as e:
                logger.debug(f"Redis lookup failed for {key}: {e}")
                return None
        
        # Enrich missing segments from Redis
        enriched_df = df.withColumn(
            "user_segment",
            coalesce(
                col("user_segment"),
                get_from_redis(col("user_id"), lit("segment"))
            )
        ).withColumn(
            "user_tier",
            coalesce(
                col("user_tier"),
                get_from_redis(col("user_id"), lit("tier"))
            )
        ).withColumn(
            "geo_country",
            coalesce(
                col("geo_country"),
                get_from_redis(col("user_id"), lit("country"))
            )
        )
        
        return enriched_df
    
    def enrich_with_session_data(self, df: DataFrame) -> DataFrame:
        """Enrich with session-level aggregations."""
        # This would typically join with session state
        # For now, we'll add session start time from metadata
        return df.withColumn(
            "session_start_ts",
            when(
                col("session_id").isNotNull(),
                col("event_ts")  # Simplified - in production, lookup actual session start
            ).otherwise(None)
        )
    
    def enrich(self, df: DataFrame) -> DataFrame:
        """Main enrichment method - applies all enrichments."""
        df = self.enrich_with_user_data(df)
        df = self.enrich_with_session_data(df)
        df = df.withColumn("enrichment_ts", current_timestamp())
        return df

