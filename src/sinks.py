"""Output sinks for processed events."""

from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery
from typing import Dict, Any, List, Optional
import logging
from datetime import datetime

logger = logging.getLogger(__name__)


class SinkManager:
    """Manages multiple output sinks."""
    
    def __init__(self, spark, config: Dict[str, Any]):
        """Initialize sink manager."""
        self.spark = spark
        self.config = config
        self.sinks_config = config.get('sinks', {})
        self.queries: List[StreamingQuery] = []
    
    def write_to_kafka(self, df: DataFrame, topic: str) -> Optional[StreamingQuery]:
        """Write DataFrame to Kafka topic."""
        if not self.sinks_config.get('kafka', {}).get('enabled', False):
            return None
        
        logger.info(f"Writing to Kafka topic: {topic}")
        
        kafka_df = df.selectExpr(
            "CAST(event_id AS STRING) AS key",
            "to_json(struct(*)) AS value"
        )
        
        query = kafka_df.writeStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", self.config['kafka']['bootstrap_servers']) \
            .option("topic", topic) \
            .option("checkpointLocation", f"{self.config['spark']['checkpoint_location']}/kafka") \
            .outputMode("append") \
            .start()
        
        self.queries.append(query)
        return query
    
    def write_to_parquet(self, df: DataFrame, path: str, partition_by: List[str] = None) -> Optional[StreamingQuery]:
        """Write DataFrame to Parquet files."""
        if not self.sinks_config.get('parquet', {}).get('enabled', False):
            return None
        
        logger.info(f"Writing to Parquet: {path}")
        
        writer = df.writeStream \
            .format("parquet") \
            .option("path", path) \
            .option("checkpointLocation", f"{self.config['spark']['checkpoint_location']}/parquet") \
            .outputMode("append")
        
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        
        query = writer.start()
        self.queries.append(query)
        return query
    
    def write_to_delta(self, df: DataFrame, path: str) -> Optional[StreamingQuery]:
        """Write DataFrame to Delta Lake."""
        if not self.sinks_config.get('delta', {}).get('enabled', False):
            return None
        
        logger.info(f"Writing to Delta Lake: {path}")
        
        query = df.writeStream \
            .format("delta") \
            .option("path", path) \
            .option("checkpointLocation", f"{self.config['spark']['checkpoint_location']}/delta") \
            .outputMode("append") \
            .start()
        
        self.queries.append(query)
        return query
    
    def write_to_clickhouse(self, df: DataFrame, table: str) -> Optional[StreamingQuery]:
        """Write DataFrame to ClickHouse (via JDBC)."""
        if not self.sinks_config.get('clickhouse', {}).get('enabled', False):
            return None
        
        clickhouse_config = self.sinks_config.get('clickhouse', {})
        host = clickhouse_config.get('host', 'localhost')
        port = clickhouse_config.get('port', 9000)
        database = clickhouse_config.get('database', 'default')
        user = clickhouse_config.get('user', 'default')
        password = clickhouse_config.get('password', '')
        
        logger.info(f"Writing to ClickHouse: {database}.{table}")
        
        jdbc_url = f"jdbc:clickhouse://{host}:{port}/{database}"
        
        def write_batch(batch_df, batch_id):
            """Write batch to ClickHouse."""
            batch_df.write \
                .format("jdbc") \
                .option("url", jdbc_url) \
                .option("dbtable", table) \
                .option("user", user) \
                .option("password", password) \
                .option("driver", "ru.yandex.clickhouse.ClickHouseDriver") \
                .mode("append") \
                .save()
        
        query = df.writeStream \
            .foreachBatch(write_batch) \
            .option("checkpointLocation", f"{self.config['spark']['checkpoint_location']}/clickhouse") \
            .outputMode("append") \
            .start()
        
        self.queries.append(query)
        return query
    
    def write_all_sinks(self, df: DataFrame) -> List[StreamingQuery]:
        """Write to all enabled sinks."""
        queries = []
        
        # Kafka sink
        if self.sinks_config.get('kafka', {}).get('enabled', False):
            kafka_topic = self.sinks_config['kafka'].get('topic', 'processed-events')
            query = self.write_to_kafka(df, kafka_topic)
            if query:
                queries.append(query)
        
        # Parquet sink
        if self.sinks_config.get('parquet', {}).get('enabled', False):
            parquet_config = self.sinks_config['parquet']
            path = parquet_config.get('path', './output/parquet')
            partition_by = parquet_config.get('partition_by', ['date', 'hour'])
            query = self.write_to_parquet(df, path, partition_by)
            if query:
                queries.append(query)
        
        # Delta sink
        if self.sinks_config.get('delta', {}).get('enabled', False):
            delta_config = self.sinks_config['delta']
            path = delta_config.get('path', './output/delta')
            query = self.write_to_delta(df, path)
            if query:
                queries.append(query)
        
        # ClickHouse sink
        if self.sinks_config.get('clickhouse', {}).get('enabled', False):
            clickhouse_config = self.sinks_config['clickhouse']
            table = clickhouse_config.get('table', 'processed_events')
            query = self.write_to_clickhouse(df, table)
            if query:
                queries.append(query)
        
        logger.info(f"Started {len(queries)} sink queries")
        return queries
    
    def await_all_queries(self):
        """Wait for all streaming queries to complete."""
        for query in self.queries:
            query.awaitTermination()

