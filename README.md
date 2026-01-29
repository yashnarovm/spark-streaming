# Real-Time Event Analytics Platform
123
End-to-end streaming analytics platform built on Apache Spark Structured Streaming + Kafka for real-time user event processing.

## Architecture

```
Kafka Topics (Events) 
    ↓
Spark Structured Streaming
    ├── Validation & Cleaning
    ├── Watermarking & Windowing
    ├── Stateful Aggregation
    ├── Enrichment (Lookup)
    ├── ML Inference
    └── Multiple Sinks
        ├── Kafka (Downstream)
        ├── Parquet/Delta (Data Lake)
        └── ClickHouse (OLAP)
```

## Features

- **Real-time Processing**: Sub-second latency event processing
- **Exactly-Once Semantics**: Guaranteed data consistency
- **ML Inference**: Online predictions for each event/session
- **Multi-Sink**: Kafka, Parquet/Delta, ClickHouse outputs
- **Observability**: Metrics, logging, distributed tracing
- **Fault Tolerance**: Checkpointing, state recovery, late event handling

## Quick Start

### Prerequisites

- Docker & Docker Compose
- Python 3.9+
- Java 11+

### Local Development

```bash
# Start infrastructure (Kafka, Zookeeper, ClickHouse, Redis)
docker-compose up -d

# Install dependencies
pip install -r requirements.txt

# Run the streaming pipeline
python src/main.py --config config/dev.yaml

# Run tests
pytest tests/ -v

# Run load tests
python tests/load_test.py
```

### Production Deployment

```bash
# Build Docker image
docker build -t spark-streaming-platform:latest .

# Deploy with Helm
helm install spark-streaming ./helm/spark-streaming

# Or use docker-compose for production
docker-compose -f docker-compose.prod.yml up -d
```

## Configuration

Edit `config/dev.yaml` or `config/prod.yaml` for environment-specific settings.

## Monitoring

- Prometheus metrics: `http://localhost:9090/metrics`
- Spark UI: `http://localhost:4040`
- Grafana dashboards: `./monitoring/grafana/dashboards/`

## Testing

- Unit tests: `pytest tests/unit/`
- Integration tests: `pytest tests/integration/`
- Load tests: `python tests/load_test.py`

