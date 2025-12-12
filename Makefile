.PHONY: help install test lint format docker-build docker-up docker-down clean

help:
	@echo "Available commands:"
	@echo "  make install      - Install dependencies"
	@echo "  make test         - Run tests"
	@echo "  make lint         - Run linter"
	@echo "  make format       - Format code"
	@echo "  make docker-build - Build Docker image"
	@echo "  make docker-up    - Start services with docker-compose"
	@echo "  make docker-down  - Stop services"
	@echo "  make clean        - Clean temporary files"

install:
	pip install -r requirements.txt

test:
	pytest tests/ -v

test-unit:
	pytest tests/unit/ -v

test-integration:
	pytest tests/integration/ -v

lint:
	flake8 src/ tests/ --max-line-length=120 --ignore=E501,W503

format:
	black src/ tests/ scripts/

docker-build:
	docker build -t spark-streaming-platform:latest .

docker-up:
	docker-compose up -d

docker-down:
	docker-compose down

docker-logs:
	docker-compose logs -f spark-streaming

clean:
	find . -type d -name __pycache__ -exec rm -r {} +
	find . -type f -name "*.pyc" -delete
	find . -type d -name "*.egg-info" -exec rm -r {} +
	rm -rf checkpoint/ output/ spark-warehouse/ metastore_db/ .pytest_cache/

load-test:
	python tests/load_test.py --num-events 10000 --events-per-second 1000

generate-events:
	python scripts/generate_test_events.py --num-events 100

setup-kafka:
	python scripts/create_kafka_topic.py --topic user-events --partitions 3

setup-clickhouse:
	clickhouse-client < scripts/setup_clickhouse.sql

