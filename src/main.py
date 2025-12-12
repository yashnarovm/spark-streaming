"""Main entry point for Spark Streaming pipeline."""

import argparse
import sys
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, from_json, to_timestamp
from pyspark.sql.types import StringType

from config import Config
from schemas import EVENT_SCHEMA
from validators import EventValidator
from enrichment import EnrichmentService
from ml_inference import MLInferenceService
from aggregations import AggregationService
from sinks import SinkManager
from observability import ObservabilityManager

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def create_spark_session(config: Config) -> SparkSession:
    """Create and configure Spark session."""
    spark_config = config.spark
    
    builder = SparkSession.builder \
        .appName(spark_config.get('app_name', 'EventAnalyticsPlatform'))
    
    # Add Spark configurations
    for key, value in spark_config.get('config', {}).items():
        builder = builder.config(key, value)
    
    spark = builder.getOrCreate()
    
    # Set log level
    spark.sparkContext.setLogLevel("WARN")
    
    logger.info("Spark session created")
    return spark


def create_streaming_source(spark: SparkSession, config: Config):
    """Create Kafka streaming source."""
    kafka_config = config.kafka
    
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_config['bootstrap_servers']) \
        .option("subscribe", kafka_config['input_topic']) \
        .option("startingOffsets", kafka_config.get('auto_offset_reset', 'earliest')) \
        .option("failOnDataLoss", "false") \
        .option("kafka.consumer.group.id", kafka_config['consumer_group']) \
        .load()
    
    # Parse JSON events
    df = df.select(
        col("key").cast(StringType()).alias("kafka_key"),
        from_json(col("value").cast(StringType()), EVENT_SCHEMA).alias("event"),
        col("timestamp").alias("kafka_timestamp"),
        col("partition"),
        col("offset")
    ).select(
        col("event.*"),
        col("kafka_timestamp"),
        col("partition"),
        col("offset")
    )
    
    # Convert event_ts to timestamp if it's a string
    if "event_ts" in df.columns:
        df = df.withColumn(
            "event_ts",
            to_timestamp(col("event_ts"))
        )
    
    logger.info("Kafka streaming source created")
    return df


def process_stream(
    spark: SparkSession,
    source_df,
    config: Config,
    observability: ObservabilityManager
):
    """Main streaming processing pipeline."""
    logger.info("Starting streaming processing pipeline")
    
    # Initialize services
    validator = EventValidator()
    enrichment_service = EnrichmentService(spark, config.enrichment)
    ml_service = MLInferenceService(spark, config.ml)
    aggregation_service = AggregationService(config.processing)
    sink_manager = SinkManager(spark, {
        'kafka': config.kafka,
        'spark': config.spark,
        'sinks': config.sinks
    })
    
    # Processing pipeline
    with observability.create_span("process_stream") if observability.tracing_enabled else None:
        # Step 1: Validation and cleaning
        df = validator.clean_and_validate(source_df)
        df = df.withColumn("processing_ts", current_timestamp())
        
        # Step 2: Enrichment
        df = enrichment_service.enrich(df)
        
        # Step 3: ML Inference
        df = ml_service.add_predictions(df)
        
        # Step 4: Write to sinks
        queries = sink_manager.write_all_sinks(df)
        
        # Step 5: Aggregations (separate queries)
        windowed_agg = aggregation_service.tumbling_window_aggregations(df)
        sliding_agg = aggregation_service.sliding_window_aggregations(df)
        session_agg = aggregation_service.session_aggregations(df)
        
        # Write aggregations to sinks
        agg_queries = []
        if config.sinks.get('parquet', {}).get('enabled', False):
            agg_path = config.sinks['parquet'].get('path', './output/parquet') + '/aggregations'
            agg_queries.append(
                sink_manager.write_to_parquet(
                    windowed_agg,
                    agg_path + '/tumbling',
                    ['date', 'hour']
                )
            )
            agg_queries.append(
                sink_manager.write_to_parquet(
                    sliding_agg,
                    agg_path + '/sliding',
                    ['date', 'hour']
                )
            )
            agg_queries.append(
                sink_manager.write_to_parquet(
                    session_agg,
                    agg_path + '/session',
                    ['date', 'hour']
                )
            )
        
        all_queries = queries + agg_queries
        
        # Monitor queries
        logger.info(f"Started {len(all_queries)} streaming queries")
        
        # Wait for termination
        for query in all_queries:
            if query:
                query.awaitTermination()


def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(description='Spark Streaming Event Analytics Platform')
    parser.add_argument(
        '--config',
        type=str,
        default='config/dev.yaml',
        help='Path to configuration file'
    )
    args = parser.parse_args()
    
    try:
        # Load configuration
        config = Config(args.config)
        logger.info(f"Configuration loaded from {args.config}")
        
        # Initialize observability
        observability = ObservabilityManager(config.observability)
        
        # Create Spark session
        spark = create_spark_session(config)
        
        # Create streaming source
        source_df = create_streaming_source(spark, config)
        
        # Process stream
        process_stream(spark, source_df, config, observability)
        
    except KeyboardInterrupt:
        logger.info("Shutting down gracefully...")
        sys.exit(0)
    except Exception as e:
        logger.error(f"Fatal error: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()

