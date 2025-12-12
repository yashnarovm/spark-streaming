"""ML model inference for real-time predictions."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col, udf, struct, current_timestamp, lit
)
from pyspark.sql.types import DoubleType, StringType
from typing import Dict, Any, List, Optional
import logging
import numpy as np
import onnxruntime as ort
import os
from pathlib import Path

logger = logging.getLogger(__name__)


class MLInferenceService:
    """Service for online ML model inference."""
    
    def __init__(self, spark: SparkSession, config: Dict[str, Any]):
        """Initialize ML inference service."""
        self.spark = spark
        self.config = config
        self.model = None
        self.model_version = "v1.0.0"
        self._load_model()
    
    def _load_model(self):
        """Load ML model (ONNX, MLflow, or PMML)."""
        model_path = self.config.get('model_path', './models/event_classifier.onnx')
        model_type = self.config.get('model_type', 'onnx')
        
        if not os.path.exists(model_path):
            logger.warning(f"Model file not found: {model_path}. Creating dummy model.")
            self.model = None
            return
        
        try:
            if model_type == 'onnx':
                self.model = ort.InferenceSession(model_path)
                logger.info(f"ONNX model loaded from {model_path}")
            else:
                logger.warning(f"Model type {model_type} not yet implemented")
                self.model = None
        except Exception as e:
            logger.error(f"Failed to load model: {e}")
            self.model = None
    
    def _extract_features(self, row: Dict[str, Any]) -> np.ndarray:
        """Extract features from event row for model input."""
        # Feature engineering: convert event to feature vector
        # In production, this would be more sophisticated
        features = []
        
        # Categorical features (one-hot encoded)
        event_type = row.get('event_type', 'unknown')
        event_types = ['page_view', 'click', 'purchase', 'signup', 'unknown']
        features.extend([1.0 if event_type == et else 0.0 for et in event_types])
        
        # User segment (encoded)
        user_segment = row.get('user_segment', 'standard')
        segments = ['premium', 'standard', 'free']
        features.extend([1.0 if user_segment == seg else 0.0 for seg in segments])
        
        # Numeric features (normalized)
        # Time of day (hour normalized to 0-1)
        if 'event_ts' in row and row['event_ts']:
            hour = row['event_ts'].hour if hasattr(row['event_ts'], 'hour') else 12
            features.append(hour / 24.0)
        else:
            features.append(0.5)
        
        # Session duration (if available)
        session_duration = row.get('session_duration', 0.0)
        features.append(min(session_duration / 3600.0, 1.0))  # Normalize to hours
        
        return np.array(features, dtype=np.float32)
    
    def _predict_single(self, features: np.ndarray) -> tuple:
        """Run inference on single event."""
        if self.model is None:
            # Dummy prediction for testing
            score = 0.5
            prediction = "neutral"
            return score, prediction
        
        try:
            # Reshape for batch of 1
            input_features = features.reshape(1, -1)
            
            # Get model input name
            input_name = self.model.get_inputs()[0].name
            
            # Run inference
            outputs = self.model.run(None, {input_name: input_features})
            
            # Extract prediction (assuming binary classification)
            score = float(outputs[0][0][1]) if len(outputs[0][0]) > 1 else float(outputs[0][0][0])
            prediction = "positive" if score > 0.5 else "negative"
            
            return score, prediction
        except Exception as e:
            logger.error(f"Inference error: {e}")
            return 0.5, "error"
    
    def predict_batch(self, events: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Batch prediction for multiple events."""
        results = []
        for event in events:
            features = self._extract_features(event)
            score, prediction = self._predict_single(features)
            results.append({
                'ml_score': score,
                'ml_prediction': prediction
            })
        return results
    
    def add_predictions(self, df: DataFrame) -> DataFrame:
        """Add ML predictions to DataFrame."""
        logger.info("Adding ML predictions to events")
        
        @udf(returnType="struct<ml_score:double,ml_prediction:string>")
        def predict_udf(event_type: str, user_segment: str, event_ts, session_duration: float):
            """UDF for ML prediction."""
            row = {
                'event_type': event_type,
                'user_segment': user_segment or 'standard',
                'event_ts': event_ts,
                'session_duration': session_duration or 0.0
            }
            features = self._extract_features(row)
            score, prediction = self._predict_single(features)
            return (score, prediction)
        
        # Add predictions
        result_df = df.withColumn(
            "prediction_result",
            predict_udf(
                col("event_type"),
                col("user_segment"),
                col("event_ts"),
                lit(0.0)  # session_duration - would come from state
            )
        ).withColumn(
            "ml_score", col("prediction_result.ml_score")
        ).withColumn(
            "ml_prediction", col("prediction_result.ml_prediction")
        ).withColumn(
            "ml_model_version", lit(self.model_version)
        ).withColumn(
            "inference_ts", current_timestamp()
        ).drop("prediction_result")
        
        return result_df

