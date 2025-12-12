"""Observability: metrics, logging, and tracing."""

import logging
import time
from typing import Dict, Any, Optional
from prometheus_client import Counter, Histogram, Gauge, start_http_server
from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery
import structlog
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter

logger = logging.getLogger(__name__)


class ObservabilityManager:
    """Manages metrics, logging, and distributed tracing."""
    
    def __init__(self, config: Dict[str, Any]):
        """Initialize observability manager."""
        self.config = config
        self.metrics_enabled = config.get('metrics', {}).get('enabled', True)
        self.tracing_enabled = config.get('tracing', {}).get('enabled', False)
        
        # Prometheus metrics
        self.events_processed = Counter(
            'events_processed_total',
            'Total number of events processed',
            ['event_type', 'status']
        )
        self.processing_latency = Histogram(
            'event_processing_latency_seconds',
            'Event processing latency',
            ['stage']
        )
        self.processing_lag = Gauge(
            'streaming_processing_lag_seconds',
            'Streaming processing lag in seconds'
        )
        self.throughput = Gauge(
            'events_throughput_per_second',
            'Events processed per second'
        )
        self.ml_inference_latency = Histogram(
            'ml_inference_latency_seconds',
            'ML inference latency'
        )
        
        # Start metrics server
        if self.metrics_enabled:
            metrics_port = config.get('metrics', {}).get('port', 9090)
            start_http_server(metrics_port)
            logger.info(f"Metrics server started on port {metrics_port}")
        
        # Setup structured logging
        self._setup_logging()
        
        # Setup tracing
        if self.tracing_enabled:
            self._setup_tracing()
    
    def _setup_logging(self):
        """Setup structured logging."""
        log_config = self.config.get('logging', {})
        log_level = log_config.get('level', 'INFO')
        log_format = log_config.get('format', 'json')
        
        logging.basicConfig(
            level=getattr(logging, log_level),
            format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        )
        
        if log_format == 'json':
            structlog.configure(
                processors=[
                    structlog.processors.TimeStamper(fmt="iso"),
                    structlog.processors.JSONRenderer()
                ],
                wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
                context_class=dict,
                logger_factory=structlog.PrintLoggerFactory(),
                cache_logger_on_first_use=True,
            )
    
    def _setup_tracing(self):
        """Setup distributed tracing."""
        trace_config = self.config.get('tracing', {})
        service_name = trace_config.get('service_name', 'spark-streaming-platform')
        
        provider = TracerProvider()
        trace.set_tracer_provider(provider)
        
        # Add OTLP exporter if endpoint provided
        endpoint = trace_config.get('endpoint')
        if endpoint:
            otlp_exporter = OTLPSpanExporter(endpoint=endpoint)
            provider.add_span_processor(BatchSpanProcessor(otlp_exporter))
        
        self.tracer = trace.get_tracer(service_name)
        logger.info("Tracing initialized")
    
    def record_event_processed(self, event_type: str, status: str = "success"):
        """Record processed event metric."""
        if self.metrics_enabled:
            self.events_processed.labels(event_type=event_type, status=status).inc()
    
    def record_processing_latency(self, stage: str, latency_seconds: float):
        """Record processing latency."""
        if self.metrics_enabled:
            self.processing_latency.labels(stage=stage).observe(latency_seconds)
    
    def record_processing_lag(self, lag_seconds: float):
        """Record streaming processing lag."""
        if self.metrics_enabled:
            self.processing_lag.set(lag_seconds)
    
    def record_throughput(self, events_per_second: float):
        """Record throughput metric."""
        if self.metrics_enabled:
            self.throughput.set(events_per_second)
    
    def record_ml_inference_latency(self, latency_seconds: float):
        """Record ML inference latency."""
        if self.metrics_enabled:
            self.ml_inference_latency.observe(latency_seconds)
    
    def log_query_progress(self, query: StreamingQuery):
        """Log streaming query progress."""
        if query.lastProgress:
            progress = query.lastProgress
            logger.info(
                f"Query progress - Batch: {progress.get('batchId')}, "
                f"Input rows: {progress.get('inputRowsPerSecond', 0)}, "
                f"Processing time: {progress.get('durationMs', {}).get('triggerExecution', 0)}ms"
            )
            
            # Update metrics
            if 'inputRowsPerSecond' in progress:
                self.record_throughput(progress['inputRowsPerSecond'])
            
            # Calculate and record lag
            if 'timestamp' in progress and 'eventTime' in progress:
                lag = (progress['timestamp'] - progress['eventTime']) / 1000.0
                self.record_processing_lag(lag)
    
    def create_span(self, operation_name: str, attributes: Dict[str, Any] = None):
        """Create a tracing span."""
        if not self.tracing_enabled:
            return None
        
        span = self.tracer.start_as_current_span(operation_name)
        if attributes:
            for key, value in attributes.items():
                span.set_attribute(key, str(value))
        return span

