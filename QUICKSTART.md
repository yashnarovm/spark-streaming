# Quick Start Guide

Get the platform running in 5 minutes!

## Prerequisites

- Docker and Docker Compose installed
- Python 3.9+ (for local development)
- Java 11+ (for Spark)

## Step 1: Start Infrastructure

```bash
docker-compose up -d
```

Wait for all services to be healthy (about 30 seconds).

## Step 2: Create Kafka Topics

```bash
python scripts/create_kafka_topic.py --topic user-events --partitions 3
python scripts/create_kafka_topic.py --topic processed-events --partitions 3
```

## Step 3: Setup ClickHouse

```bash
docker exec -i clickhouse clickhouse-client < scripts/setup_clickhouse.sql
```

## Step 4: Generate Test Events

```bash
python scripts/generate_test_events.py --num-events 100 --rate 10
```

## Step 5: Run the Pipeline

```bash
# Install dependencies
pip install -r requirements.txt

# Run the streaming pipeline
python run.py --config config/dev.yaml
```

## Step 6: Monitor

- **Spark UI**: http://localhost:4040
- **Prometheus**: http://localhost:9091
- **Grafana**: http://localhost:3000 (admin/admin)

## Verify Results

### Check Kafka Output

```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic processed-events \
  --from-beginning
```

### Check ClickHouse

```bash
docker exec -it clickhouse clickhouse-client --query \
  "SELECT count(*) FROM events.processed_events"
```

### Check Parquet Output

```bash
ls -la output/parquet/
```

## Troubleshooting

### Kafka not accessible

```bash
docker-compose logs kafka
```

### Spark fails to start

Check Java version:
```bash
java -version  # Should be 11+
```

### ClickHouse connection error

```bash
docker-compose restart clickhouse
```

## Next Steps

- Read [ARCHITECTURE.md](ARCHITECTURE.md) for system design
- Read [DEPLOYMENT.md](DEPLOYMENT.md) for production deployment
- Run load tests: `python tests/load_test.py --num-events 10000`

## Common Commands

```bash
# View logs
docker-compose logs -f spark-streaming

# Stop everything
docker-compose down

# Clean up data
make clean

# Run tests
make test
```

