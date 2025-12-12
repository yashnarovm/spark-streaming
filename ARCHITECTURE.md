# Architecture Documentation

## System Overview

The Real-Time Event Analytics Platform processes user events in real-time using Apache Spark Structured Streaming with Kafka as the event source.

## Architecture Diagram

```
┌─────────────┐
│   Kafka     │  User Events (JSON/Avro)
│   Topics    │
└──────┬──────┘
       │
       ▼
┌─────────────────────────────────────┐
│   Spark Structured Streaming        │
│                                     │
│  ┌───────────────────────────────┐  │
│  │ 1. Validation & Cleaning      │  │
│  └───────────────┬───────────────┘  │
│                  ▼                  │
│  ┌───────────────────────────────┐  │
│  │ 2. Watermarking & Windowing  │  │
│  └───────────────┬───────────────┘  │
│                  ▼                  │
│  ┌───────────────────────────────┐  │
│  │ 3. Enrichment (Lookup)       │  │
│  │    - User segments            │  │
│  │    - Redis cache              │  │
│  └───────────────┬───────────────┘  │
│                  ▼                  │
│  ┌───────────────────────────────┐  │
│  │ 4. ML Inference              │  │
│  │    - ONNX model              │  │
│  │    - Real-time predictions   │  │
│  └───────────────┬───────────────┘  │
│                  ▼                  │
│  ┌───────────────────────────────┐  │
│  │ 5. Aggregations              │  │
│  │    - Tumbling windows         │  │
│  │    - Sliding windows          │  │
│  │    - Session windows          │  │
│  └───────────────┬───────────────┘  │
└──────────────────┼──────────────────┘
                   │
       ┌───────────┼───────────┐
       ▼           ▼           ▼
  ┌────────┐  ┌────────┐  ┌──────────┐
  │ Kafka  │  │Parquet/│  │ClickHouse│
  │(Down-  │  │ Delta  │  │  (OLAP)  │
  │stream) │  │(Data   │  │          │
  │        │  │ Lake)  │  │          │
  └────────┘  └────────┘  └──────────┘
```

## Components

### 1. Event Source (Kafka)

- **Input Topic**: `user-events`
- **Format**: JSON or Avro
- **Schema**: See `src/schemas.py`

### 2. Processing Pipeline

#### Validation & Cleaning
- Removes malformed events
- Validates required fields
- Trims whitespace
- Filters invalid data

#### Watermarking
- Handles late-arriving events
- Configurable watermark delay (default: 10 minutes)
- Enables windowed aggregations

#### Windowing
- **Tumbling Windows**: Non-overlapping 5-minute windows
- **Sliding Windows**: 5-minute windows with 1-minute slide
- **Session Windows**: Session-based grouping

#### Enrichment
- User profile data (segments, tiers)
- Geographic data
- Device information
- Redis caching for lookups

#### ML Inference
- Real-time predictions per event
- ONNX model support
- Batch inference for efficiency
- Model versioning

#### Aggregations
- User-level metrics
- Session-level metrics
- Windowed aggregations
- Stateful processing

### 3. Output Sinks

#### Kafka
- Processed events for downstream consumers
- Exactly-once semantics
- JSON format

#### Parquet/Delta
- Data lake storage
- Partitioned by date/hour
- Supports time travel (Delta)
- Optimized for analytics

#### ClickHouse
- OLAP database
- Real-time queries
- High-performance aggregations
- MergeTree engine

## Data Flow

1. **Event Ingestion**: Events arrive in Kafka topic
2. **Stream Processing**: Spark reads from Kafka in micro-batches
3. **Validation**: Events are cleaned and validated
4. **Enrichment**: Events are enriched with lookup data
5. **ML Inference**: Predictions are added to events
6. **Aggregation**: Windowed aggregations are computed
7. **Output**: Results written to multiple sinks
8. **Checkpointing**: State and offsets are checkpointed

## Exactly-Once Semantics

The platform ensures exactly-once processing through:

1. **Kafka Consumer**: Manual offset management
2. **Checkpointing**: State stored in reliable storage (S3/HDFS)
3. **Idempotent Writes**: Sinks support idempotent operations
4. **Transaction Log**: Delta Lake transaction log
5. **State Store**: HDFS-backed state store

## Fault Tolerance

- **Checkpoint Recovery**: Automatic recovery from checkpoints
- **State Recovery**: State store recovery on restart
- **Late Event Handling**: Watermarking handles late events
- **Retry Logic**: Automatic retry on transient failures
- **Dead Letter Queue**: Invalid events can be sent to DLQ

## Performance Characteristics

### Latency
- **End-to-end**: < 5 seconds (p95)
- **Processing**: < 1 second per micro-batch
- **ML Inference**: < 100ms per event

### Throughput
- **Target**: 10,000+ events/second
- **Scaling**: Horizontal scaling with multiple Spark executors
- **Bottlenecks**: ML inference, enrichment lookups

### Resource Usage
- **Memory**: 4-8GB per executor
- **CPU**: 2-4 cores per executor
- **Storage**: Checkpoint size depends on state retention

## Monitoring & Observability

### Metrics (Prometheus)
- Event processing rate
- Processing latency
- Processing lag
- ML inference latency
- Error rates

### Logging
- Structured JSON logs
- Correlation IDs for tracing
- Log levels: DEBUG, INFO, WARN, ERROR

### Tracing
- OpenTelemetry integration
- Distributed tracing across services
- Jaeger/Zipkin support

## Security

- **Kafka**: SASL/SSL authentication
- **S3**: IAM roles and access keys
- **ClickHouse**: User/password authentication
- **Network**: TLS encryption in transit
- **Data**: Encryption at rest

## Scalability

### Horizontal Scaling
- Multiple Spark executors
- Kafka consumer groups
- Partition parallelism

### Vertical Scaling
- Increase executor memory/CPU
- Optimize Spark configurations
- Tune Kafka consumer settings

## Future Enhancements

- [ ] Support for Avro schema registry
- [ ] MLflow model serving integration
- [ ] Real-time feature store
- [ ] GraphQL API for queries
- [ ] Multi-region deployment
- [ ] Advanced alerting rules

