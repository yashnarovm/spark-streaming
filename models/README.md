# ML Models

This directory contains ML models for real-time inference.

## Model Format

The platform supports:
- **ONNX**: Recommended for production (fast inference)
- **MLflow**: For model versioning and tracking
- **PMML**: Legacy format support

## Adding a Model

1. Train your model and export to ONNX:
```python
import onnx
# ... training code ...
onnx_model = convert_to_onnx(your_model)
onnx.save(onnx_model, "models/event_classifier.onnx")
```

2. Update `config/dev.yaml` or `config/prod.yaml`:
```yaml
ml:
  model_path: "./models/event_classifier.onnx"
  model_type: "onnx"
```

3. The model will be automatically loaded on startup.

## Model Input/Output

The model should accept feature vectors extracted from events:
- Input: Feature array (normalized)
- Output: Prediction score and class

See `src/ml_inference.py` for feature extraction logic.

