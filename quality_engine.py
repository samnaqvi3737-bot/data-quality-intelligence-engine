import logging
import json
from typing import Dict, List, Any, Optional
from dataclasses import dataclass
from datetime import datetime, timedelta
import numpy as np
from sklearn.ensemble import IsolationForest
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType
import yaml

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@dataclass
class ValidationResult:
    rule_id: str
    source: str
    table: str
    passed: bool
    metric_value: float
    threshold: float
    timestamp: datetime
    error_message: Optional[str] = None
    records_failed: int = 0


class SchemaRegistry:
    """Maintains schema versions and validates schema compatibility"""
    
    def __init__(self, storage_path: str):
        self.storage_path = storage_path
        self.schemas = {}
    
    def register_schema(self, source: str, table: str, schema: Dict[str, str]) -> str:
        """Register new schema version"""
        key = f"{source}.{table}"
        version = len(self.schemas.get(key, [])) + 1
        
        if key not in self.schemas:
            self.schemas[key] = []
        
        schema_record = {
            "version": version,
            "timestamp": datetime.utcnow().isoformat(),
            "schema": schema
        }
        self.schemas[key].append(schema_record)
        logger.info(f"Registered schema {key} version {version}")
        return f"v{version}"
    
    def detect_drift(self, source: str, table: str, new_schema: Dict[str, str]) -> Dict[str, Any]:
        """Detect schema changes from current version"""
        key = f"{source}.{table}"
        
        if key not in self.schemas or not self.schemas[key]:
            return {"drift_detected": False, "changes": []}
        
        current_schema = self.schemas[key][-1]["schema"]
        changes = []
        
        # Check for added columns
        for col, col_type in new_schema.items():
            if col not in current_schema:
                changes.append({
                    "type": "column_added",
                    "column": col,
                    "column_type": col_type
                })
        
        # Check for removed columns
        for col in current_schema:
            if col not in new_schema:
                changes.append({
                    "type": "column_removed",
                    "column": col
                })
        
        # Check for type changes
        for col, col_type in new_schema.items():
            if col in current_schema and current_schema[col] != col_type:
                changes.append({
                    "type": "type_changed",
                    "column": col,
                    "old_type": current_schema[col],
                    "new_type": col_type
                })
        
        return {
            "drift_detected": len(changes) > 0,
            "changes": changes,
            "timestamp": datetime.utcnow().isoformat()
        }


class AnomalyDetector:
    """Statistical and machine learning based anomaly detection"""
    
    def __init__(self):
        self.baseline_stats = {}
        self.iso_forest = IsolationForest(contamination=0.05, random_state=42)
    
    def detect_row_count_anomaly(
        self, 
        current_count: int, 
        baseline_data: List[int],
        std_threshold: float = 2.0
    ) -> Dict[str, Any]:
        """Detect anomalies in record counts using z-score"""
        
        mean = np.mean(baseline_data)
        std = np.std(baseline_data)
        z_score = abs((current_count - mean) / std) if std > 0 else 0
        
        is_anomaly = z_score > std_threshold
        
        return {
            "is_anomaly": is_anomaly,
            "current_count": current_count,
            "expected_count": int(mean),
            "z_score": z_score,
            "threshold": std_threshold
        }
    
    def detect_distribution_anomaly(
        self,
        current_values: np.ndarray,
        baseline_values: np.ndarray
    ) -> Dict[str, Any]:
        """Detect distribution changes using Isolation Forest"""
        
        combined = np.concatenate([baseline_values, current_values]).reshape(-1, 1)
        predictions = self.iso_forest.fit_predict(combined)
        
        current_anomaly_ratio = (predictions[-len(current_values):] == -1).mean()
        
        return {
            "is_anomaly": current_anomaly_ratio > 0.05,
            "anomaly_ratio": float(current_anomaly_ratio),
            "threshold": 0.05
        }
    
    def detect_null_pattern_anomaly(
        self,
        current_null_pct: float,
        baseline_null_pcts: List[float],
        threshold: float = 2.0
    ) -> Dict[str, Any]:
        """Detect changes in null value patterns"""
        
        mean_null = np.mean(baseline_null_pcts)
        std_null = np.std(baseline_null_pcts)
        z_score = abs((current_null_pct - mean_null) / std_null) if std_null > 0 else 0
        
        is_anomaly = z_score > threshold
        
        return {
            "is_anomaly": is_anomaly,
            "current_null_pct": current_null_pct,
            "baseline_mean_null_pct": mean_null,
            "z_score": z_score
        }


class QualityRulesEngine:
    """Evaluates quality rules against data"""
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
    
    def evaluate_not_null_rule(self, df: DataFrame, column: str, threshold: float = 0.99) -> ValidationResult:
        """Check NULL values don't exceed threshold"""
        
        total_rows = df.count()
        non_null_rows = df.filter(F.col(column).isNotNull()).count()
        non_null_ratio = non_null_rows / total_rows if total_rows > 0 else 0
        
        passed = non_null_ratio >= threshold
        
        return ValidationResult(
            rule_id=f"not_null_{column}",
            source="source",
            table="table",
            passed=passed,
            metric_value=non_null_ratio,
            threshold=threshold,
            timestamp=datetime.utcnow(),
            records_failed=total_rows - non_null_rows
        )
    
    def evaluate_uniqueness_rule(self, df: DataFrame, column: str, threshold: float = 0.95) -> ValidationResult:
        """Check uniqueness constraint"""
        
        total_rows = df.count()
        unique_rows = df.select(column).distinct().count()
        uniqueness_ratio = unique_rows / total_rows if total_rows > 0 else 0
        
        passed = uniqueness_ratio >= threshold
        
        return ValidationResult(
            rule_id=f"unique_{column}",
            source="source",
            table="table",
            passed=passed,
            metric_value=uniqueness_ratio,
            threshold=threshold,
            timestamp=datetime.utcnow()
        )
    
    def evaluate_range_rule(
        self,
        df: DataFrame,
        column: str,
        min_val: float,
        max_val: float,
        threshold: float = 0.99
    ) -> ValidationResult:
        """Check column values within range"""
        
        total_rows = df.count()
        valid_rows = df.filter((F.col(column) >= min_val) & (F.col(column) <= max_val)).count()
        valid_ratio = valid_rows / total_rows if total_rows > 0 else 0
        
        passed = valid_ratio >= threshold
        
        return ValidationResult(
            rule_id=f"range_{column}",
            passed=passed,
            metric_value=valid_ratio,
            threshold=threshold,
            timestamp=datetime.utcnow(),
            source="source",
            table="table",
            records_failed=total_rows - valid_rows
        )


class QualityMonitor:
    """Orchestrates quality monitoring across data pipelines"""
    
    def __init__(self, config_path: str):
        self.config_path = config_path
        self.spark = SparkSession.builder.appName("QualityMonitor").getOrCreate()
        self.schema_registry = SchemaRegistry("./schemas")
        self.anomaly_detector = AnomalyDetector()
        self.rules_engine = QualityRulesEngine(self.spark)
        self.results_history = []
    
    def load_rules(self) -> List[Dict[str, Any]]:
        """Load quality rules from YAML config"""
        with open(self.config_path, 'r') as f:
            config = yaml.safe_load(f)
        return config.get('rules', [])
    
    def execute_checks(self, source: str, database: str, schema: str) -> Dict[str, Any]:
        """Execute all quality checks"""
        
        rules = self.load_rules()
        results = []
        
        for rule in rules:
            if rule['source'] == source:
                table = rule.get('table', f"{database}.{schema}")
                
                try:
                    df = self._load_data(source, table)
                    
                    if rule['rule_type'] == 'not_null':
                        result = self.rules_engine.evaluate_not_null_rule(
                            df,
                            rule['column'],
                            rule.get('threshold', 0.99)
                        )
                    elif rule['rule_type'] == 'uniqueness':
                        result = self.rules_engine.evaluate_uniqueness_rule(
                            df,
                            rule['column'],
                            rule.get('threshold', 0.95)
                        )
                    elif rule['rule_type'] == 'row_count_anomaly':
                        result = self._check_row_count_anomaly(df, rule)
                    
                    results.append(result)
                    self.results_history.append(result)
                    
                except Exception as e:
                    logger.error(f"Error executing rule {rule['name']}: {str(e)}")
        
        return {
            "timestamp": datetime.utcnow().isoformat(),
            "total_checks": len(results),
            "passed": sum(1 for r in results if r.passed),
            "failed": sum(1 for r in results if not r.passed),
            "results": results
        }
    
    def _load_data(self, source: str, table: str) -> DataFrame:
        """Load data from configured source"""
        if source == "snowflake":
            return self.spark.read.format("snowflake").option("dbtable", table).load()
        elif source == "bigquery":
            return self.spark.read.format("bigquery").option("table", table).load()
        else:
            raise ValueError(f"Unsupported source: {source}")
    
    def _check_row_count_anomaly(self, df: DataFrame, rule: Dict[str, Any]) -> ValidationResult:
        """Check for record count anomalies"""
        current_count = df.count()
        result = self.anomaly_detector.detect_row_count_anomaly(
            current_count,
            [1000, 1050, 980, 1020, 1000],  # baseline
            rule.get('std_threshold', 2.0)
        )
        
        return ValidationResult(
            rule_id=rule['name'],
            source=rule['source'],
            table=rule['table'],
            passed=not result['is_anomaly'],
            metric_value=current_count,
            threshold=result['expected_count'],
            timestamp=datetime.utcnow()
        )


class StreamValidator:
    """Real-time validation for streaming data"""
    
    def __init__(self, kafka_brokers: List[str], topic: str):
        self.kafka_brokers = kafka_brokers
        self.topic = topic
        self.spark = SparkSession.builder.appName("StreamValidator").getOrCreate()
    
    def validate_stream(
        self,
        schema_registry_url: str,
        anomaly_models: List[str]
    ) -> Any:
        """Validate streaming data in real-time"""
        
        kafka_stream = self.spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", ",".join(self.kafka_brokers)) \
            .option("subscribe", self.topic) \
            .load()
        
        validated_stream = kafka_stream \
            .select(F.col("value").cast("string")) \
            .filter(F.length(F.col("value")) > 0)
        
        query = validated_stream.writeStream \
            .format("console") \
            .option("checkpointLocation", "/tmp/stream_checkpoint") \
            .start()
        
        return query


if __name__ == "__main__":
    # Example usage
    monitor = QualityMonitor("config/rules.yaml")
    results = monitor.execute_checks(
        source="snowflake",
        database="raw",
        schema="transactions"
    )
    print(json.dumps(results, default=str, indent=2))
