# Deployment Guide

## Prerequisites

- Docker and Docker Compose (for local development)
- Kubernetes cluster (for production)
- Kafka cluster (3+ brokers recommended)
- ClickHouse cluster (for OLAP queries)
- Redis (for caching)
- S3-compatible storage (for checkpoints and data lake)

## Local Development

### 1. Start Infrastructure

```bash
docker-compose up -d
```

This starts:
- Kafka + Zookeeper
- Redis
- ClickHouse
- Prometheus
- Grafana

### 2. Setup Kafka Topics

```bash
make setup-kafka
# Or manually:
python scripts/create_kafka_topic.py --topic user-events --partitions 3
python scripts/create_kafka_topic.py --topic processed-events --partitions 3
```

### 3. Setup ClickHouse

```bash
clickhouse-client < scripts/setup_clickhouse.sql
```

### 4. Generate Test Events

```bash
make generate-events
# Or:
python scripts/generate_test_events.py --num-events 1000
```

### 5. Run the Pipeline

```bash
python src/main.py --config config/dev.yaml
```

## Production Deployment

### Option 1: Kubernetes with Helm

```bash
# Build and push Docker image
docker build -t your-registry/spark-streaming-platform:latest .
docker push your-registry/spark-streaming-platform:latest

# Update Helm values
vim helm/spark-streaming/values.yaml

# Deploy
helm install spark-streaming ./helm/spark-streaming \
  --set image.repository=your-registry/spark-streaming-platform \
  --set config.kafka.bootstrap_servers=kafka-1:9092,kafka-2:9092,kafka-3:9092 \
  --set config.sinks.parquet.path=s3a://your-bucket/events/parquet \
  --set config.sinks.delta.path=s3a://your-bucket/events/delta
```

### Option 2: Docker Compose (Production)

```bash
docker-compose -f docker-compose.prod.yml up -d
```

### Configuration

Update `config/prod.yaml` with production settings:
- Kafka bootstrap servers
- S3 credentials for checkpoints
- ClickHouse connection details
- ML model path (S3 or local)

### Environment Variables

```bash
export KAFKA_BOOTSTRAP_SERVERS=kafka-1:9092,kafka-2:9092,kafka-3:9092
export CLICKHOUSE_HOST=clickhouse-cluster
export CLICKHOUSE_USER=default
export CLICKHOUSE_PASSWORD=your-password
export AWS_ACCESS_KEY_ID=your-key
export AWS_SECRET_ACCESS_KEY=your-secret
```

## Monitoring

### Access Dashboards

- Spark UI: `http://localhost:4040`
- Prometheus: `http://localhost:9091`
- Grafana: `http://localhost:3000` (admin/admin)

### Key Metrics

- `events_processed_total`: Total events processed
- `event_processing_latency_seconds`: Processing latency
- `streaming_processing_lag_seconds`: Processing lag
- `events_throughput_per_second`: Throughput

### Alerts

Configure alerts in Prometheus/Grafana for:
- Processing lag > 60 seconds
- Throughput < threshold
- Error rate > 1%

## Scaling

### Horizontal Scaling

For Kafka consumers, run multiple instances with the same consumer group:
```bash
kubectl scale deployment spark-streaming --replicas=3
```

### Vertical Scaling

Adjust resources in `helm/spark-streaming/values.yaml`:
```yaml
resources:
  limits:
    cpu: 8
    memory: 16Gi
  requests:
    cpu: 4
    memory: 8Gi
```

## Troubleshooting

### Checkpoint Issues

If checkpoint is corrupted:
```bash
# Backup and reset checkpoint
mv checkpoint checkpoint.backup
# Restart the application
```

### Kafka Connection Issues

Verify Kafka connectivity:
```bash
kafka-console-consumer --bootstrap-server localhost:9092 --topic user-events
```

### ClickHouse Connection

Test ClickHouse:
```bash
clickhouse-client --host localhost --query "SELECT 1"
```

## Backup and Recovery

### Checkpoint Backup

Regularly backup checkpoint directories:
```bash
aws s3 sync checkpoint/ s3://backups/checkpoints/$(date +%Y%m%d)/
```

### Data Recovery

The platform supports exactly-once semantics. On restart, it will:
1. Resume from last checkpoint
2. Process events from last committed offset
3. Maintain state consistency

