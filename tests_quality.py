import pytest
from datetime import datetime
from quality_engine import (
    SchemaRegistry,
    AnomalyDetector,
    ValidationResult,
    QualityRulesEngine
)
import numpy as np


class TestSchemaRegistry:
    
    def test_register_schema(self):
        registry = SchemaRegistry("./test_schemas")
        schema = {"id": "int", "name": "string", "amount": "double"}
        
        version = registry.register_schema("snowflake", "transactions", schema)
        assert version == "v1"
    
    def test_detect_schema_drift(self):
        registry = SchemaRegistry("./test_schemas")
        schema_v1 = {"id": "int", "name": "string"}
        schema_v2 = {"id": "int", "name": "string", "email": "string"}
        
        registry.register_schema("snowflake", "users", schema_v1)
        drift = registry.detect_drift("snowflake", "users", schema_v2)
        
        assert drift["drift_detected"] == True
        assert len(drift["changes"]) == 1
        assert drift["changes"][0]["type"] == "column_added"


class TestAnomalyDetector:
    
    def test_row_count_anomaly_normal(self):
        detector = AnomalyDetector()
        baseline = [1000, 1050, 980, 1020, 1000]
        current_count = 1010
        
        result = detector.detect_row_count_anomaly(current_count, baseline, std_threshold=2.0)
        assert result["is_anomaly"] == False
    
    def test_row_count_anomaly_detected(self):
        detector = AnomalyDetector()
        baseline = [1000, 1000, 1000, 1000, 1000]
        current_count = 5000  # Extreme outlier
        
        result = detector.detect_row_count_anomaly(current_count, baseline, std_threshold=2.0)
        assert result["is_anomaly"] == True
        assert result["z_score"] > 2.0
    
    def test_null_pattern_anomaly(self):
        detector = AnomalyDetector()
        baseline_nulls = [0.01, 0.02, 0.015, 0.018, 0.02]
        current_null = 0.5  # Significant increase
        
        result = detector.detect_null_pattern_anomaly(current_null, baseline_nulls, threshold=2.0)
        assert result["is_anomaly"] == True


class TestValidationResult:
    
    def test_validation_result_passed(self):
        result = ValidationResult(
            rule_id="test_rule",
            source="snowflake",
            table="transactions",
            passed=True,
            metric_value=0.98,
            threshold=0.95,
            timestamp=datetime.utcnow()
        )
        
        assert result.passed == True
        assert result.metric_value >= result.threshold


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
