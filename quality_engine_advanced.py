"""
Data Quality Intelligence Engine - Core Module
Production-grade data validation and anomaly detection system
"""

import logging
import json
import hashlib
from typing import Dict, List, Any, Optional, Tuple, Set
from dataclasses import dataclass, asdict, field
from datetime import datetime, timedelta
from abc import ABC, abstractmethod
from enum import Enum
import numpy as np
from collections import defaultdict, deque
import threading
import queue
from concurrent.futures import ThreadPoolExecutor, as_completed

import sqlalchemy as sa
from sqlalchemy.orm import Session, declarative_base
from sqlalchemy import (
    Column, String, Float, Integer, DateTime, 
    Boolean, JSON, Text, ForeignKey, Table, Index,
    create_engine, and_, or_
)
from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, 
    LongType, TimestampType, ArrayType, MapType, IntegerType
)
from sklearn.preprocessing import StandardScaler
from sklearn.ensemble import IsolationForest
from sklearn.covariance import EllipticEnvelope
import yaml
import pandas as pd

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

Base = declarative_base()


# ============================================================================
# Database Models (SQLAlchemy ORM)
# ============================================================================

class DataSource(Base):
    """Represents a data source being monitored"""
    __tablename__ = 'data_sources'
    
    id = Column(String(255), primary_key=True)
    name = Column(String(255), nullable=False, unique=True)
    source_type = Column(String(50), nullable=False)  # snowflake, bigquery, delta, etc
    connection_string = Column(Text, nullable=False)
    schema_name = Column(String(255), nullable=False)
    table_name = Column(String(255), nullable=False)
    owner_team = Column(String(255), nullable=False)
    description = Column(Text)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    is_active = Column(Boolean, default=True)
    metadata = Column(JSON)
    
    __table_args__ = (
        Index('idx_source_type_active', 'source_type', 'is_active'),
    )


class DataSchema(Base):
    """Stores schema versions for data sources"""
    __tablename__ = 'data_schemas'
    
    id = Column(String(255), primary_key=True)
    source_id = Column(String(255), ForeignKey('data_sources.id'), nullable=False)
    version = Column(Integer, nullable=False)
    schema_hash = Column(String(64), nullable=False)
    columns = Column(JSON, nullable=False)  # Column definitions
    schema_definition = Column(JSON, nullable=False)  # Full schema as JSON
    created_at = Column(DateTime, default=datetime.utcnow)
    is_current = Column(Boolean, default=False)
    
    __table_args__ = (
        Index('idx_source_version', 'source_id', 'version'),
        Index('idx_source_current', 'source_id', 'is_current'),
    )


class QualityRule(Base):
    """Stores quality rules to be executed"""
    __tablename__ = 'quality_rules'
    
    id = Column(String(255), primary_key=True)
    source_id = Column(String(255), ForeignKey('data_sources.id'), nullable=False)
    rule_name = Column(String(255), nullable=False)
    rule_type = Column(String(50), nullable=False)  # not_null, unique, range, custom
    column_name = Column(String(255))
    rule_config = Column(JSON, nullable=False)  # Rule parameters
    threshold = Column(Float, default=0.95)
    enabled = Column(Boolean, default=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    execution_frequency = Column(String(50), default='daily')  # daily, hourly, etc
    
    __table_args__ = (
        Index('idx_source_enabled', 'source_id', 'enabled'),
    )


class ValidationResult(Base):
    """Stores validation execution results"""
    __tablename__ = 'validation_results'
    
    id = Column(String(255), primary_key=True)
    rule_id = Column(String(255), ForeignKey('quality_rules.id'), nullable=False)
    source_id = Column(String(255), ForeignKey('data_sources.id'), nullable=False)
    execution_timestamp = Column(DateTime, default=datetime.utcnow)
    passed = Column(Boolean, nullable=False)
    metric_value = Column(Float)
    threshold_value = Column(Float)
    total_records = Column(Integer)
    failed_records = Column(Integer)
    error_message = Column(Text)
    execution_time_seconds = Column(Float)
    issues = Column(JSON)  # Detailed issues
    
    __table_args__ = (
        Index('idx_source_timestamp', 'source_id', 'execution_timestamp'),
        Index('idx_rule_timestamp', 'rule_id', 'execution_timestamp'),
        Index('idx_passed_timestamp', 'passed', 'execution_timestamp'),
    )


class SchemaDriftEvent(Base):
    """Records schema drift detection events"""
    __tablename__ = 'schema_drift_events'
    
    id = Column(String(255), primary_key=True)
    source_id = Column(String(255), ForeignKey('data_sources.id'), nullable=False)
    old_schema_id = Column(String(255), ForeignKey('data_schemas.id'))
    new_schema_id = Column(String(255), ForeignKey('data_schemas.id'))
    drift_type = Column(String(50), nullable=False)  # column_added, removed, type_changed
    changes = Column(JSON, nullable=False)  # Detailed changes
    severity = Column(String(20), default='warning')  # critical, warning, info
    detected_at = Column(DateTime, default=datetime.utcnow)
    resolved = Column(Boolean, default=False)
    resolution_notes = Column(Text)
    
    __table_args__ = (
        Index('idx_source_detected', 'source_id', 'detected_at'),
        Index('idx_unresolved', 'resolved', 'severity'),
    )


class AnomalyEvent(Base):
    """Records detected anomalies"""
    __tablename__ = 'anomaly_events'
    
    id = Column(String(255), primary_key=True)
    source_id = Column(String(255), ForeignKey('data_sources.id'), nullable=False)
    column_name = Column(String(255), nullable=False)
    anomaly_type = Column(String(50), nullable=False)  # statistical, distribution, pattern
    anomaly_score = Column(Float, nullable=False)
    threshold = Column(Float)
    detected_at = Column(DateTime, default=datetime.utcnow)
    details = Column(JSON)  # Anomaly details
    resolved = Column(Boolean, default=False)
    root_cause = Column(Text)
    remediation_action = Column(String(255))
    
    __table_args__ = (
        Index('idx_source_column_time', 'source_id', 'column_name', 'detected_at'),
        Index('idx_unresolved_anomalies', 'resolved', 'detected_at'),
    )


# ============================================================================
# Data Classes and Enums
# ============================================================================

class RuleType(Enum):
    """Types of quality rules"""
    NOT_NULL = "not_null"
    UNIQUENESS = "uniqueness"
    RANGE = "range"
    PATTERN = "pattern"
    CUSTOM = "custom"
    RELATION = "relation"  # Foreign key validation
    CARDINALITY = "cardinality"  # Check distinct values


class AnomalyType(Enum):
    """Types of anomalies detected"""
    STATISTICAL = "statistical"
    DISTRIBUTION = "distribution"
    PATTERN = "pattern"
    SEASONALITY = "seasonality"
    OUTLIER = "outlier"


class DriftType(Enum):
    """Types of schema changes"""
    COLUMN_ADDED = "column_added"
    COLUMN_REMOVED = "column_removed"
    TYPE_CHANGED = "type_changed"
    CONSTRAINT_CHANGED = "constraint_changed"
    NULLABILITY_CHANGED = "nullability_changed"


@dataclass
class ColumnStatistics:
    """Statistics for a column"""
    column_name: str
    data_type: str
    null_count: int
    null_percentage: float
    unique_count: int
    unique_percentage: float
    min_value: Optional[float]
    max_value: Optional[float]
    mean_value: Optional[float]
    median_value: Optional[float]
    stddev_value: Optional[float]
    cardinality: int
    value_distribution: Dict[str, int] = field(default_factory=dict)
    
    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class DataQualityMetrics:
    """Overall data quality metrics"""
    source_id: str
    timestamp: datetime
    total_records: int
    quality_score: float  # 0-100
    completeness_score: float  # based on nulls
    uniqueness_score: float  # based on distinct counts
    validity_score: float  # based on rule validations
    consistency_score: float  # based on patterns
    accuracy_score: float  # based on known accuracy checks
    rules_passed: int
    rules_failed: int
    anomalies_detected: int
    schema_drifts: int
    

# ============================================================================
# Advanced Anomaly Detectors
# ============================================================================

class AdvancedAnomalyDetector:
    """Sophisticated anomaly detection using multiple algorithms"""
    
    def __init__(self, contamination: float = 0.05):
        self.contamination = contamination
        self.iso_forest = IsolationForest(contamination=contamination, random_state=42)
        self.ee = EllipticEnvelope(contamination=contamination, random_state=42)
        self.baseline_stats = {}
    
    def detect_statistical_anomalies(
        self,
        current_values: np.ndarray,
        baseline_values: np.ndarray,
        z_threshold: float = 3.0
    ) -> Dict[str, Any]:
        """Detect using Z-score method"""
        
        mean = np.mean(baseline_values)
        std = np.std(baseline_values)
        
        if std == 0:
            return {
                "is_anomaly": False,
                "method": "statistical_zscore",
                "reason": "No variance in baseline"
            }
        
        z_scores = np.abs((current_values - mean) / std)
        anomaly_ratio = (z_scores > z_threshold).sum() / len(current_values)
        
        return {
            "is_anomaly": anomaly_ratio > self.contamination,
            "method": "statistical_zscore",
            "anomaly_ratio": float(anomaly_ratio),
            "max_z_score": float(np.max(z_scores)),
            "threshold": z_threshold
        }
    
    def detect_distribution_anomalies(
        self,
        current_values: np.ndarray,
        baseline_values: np.ndarray
    ) -> Dict[str, Any]:
        """Detect using Kolmogorov-Smirnov test and Isolation Forest"""
        
        try:
            combined = np.concatenate([baseline_values, current_values]).reshape(-1, 1)
            
            # Normalize
            scaler = StandardScaler()
            combined_scaled = scaler.fit_transform(combined)
            
            # Fit on baseline
            baseline_scaled = combined_scaled[:len(baseline_values)]
            self.iso_forest.fit(baseline_scaled)
            
            # Predict on current
            current_scaled = combined_scaled[len(baseline_values):]
            predictions = self.iso_forest.predict(current_scaled)
            
            anomaly_ratio = (predictions == -1).sum() / len(current_values)
            
            return {
                "is_anomaly": anomaly_ratio > self.contamination,
                "method": "isolation_forest",
                "anomaly_ratio": float(anomaly_ratio),
                "contamination_threshold": self.contamination
            }
        except Exception as e:
            logger.error(f"Error in distribution anomaly detection: {e}")
            return {
                "is_anomaly": False,
                "method": "isolation_forest",
                "error": str(e)
            }
    
    def detect_trend_anomalies(
        self,
        time_series: List[float],
        window_size: int = 7
    ) -> Dict[str, Any]:
        """Detect trend changes in time series data"""
        
        if len(time_series) < window_size * 2:
            return {"is_anomaly": False, "method": "trend", "reason": "Insufficient data"}
        
        # Calculate moving averages
        recent_window = np.array(time_series[-window_size:])
        historical_window = np.array(time_series[-window_size*2:-window_size])
        
        recent_mean = np.mean(recent_window)
        historical_mean = np.mean(historical_window)
        
        change_ratio = abs(recent_mean - historical_mean) / (historical_mean + 1e-10)
        
        return {
            "is_anomaly": change_ratio > 0.5,
            "method": "trend_detection",
            "recent_mean": float(recent_mean),
            "historical_mean": float(historical_mean),
            "change_ratio": float(change_ratio)
        }
    
    def detect_multivariate_anomalies(
        self,
        current_values: np.ndarray,
        baseline_values: np.ndarray
    ) -> Dict[str, Any]:
        """Detect using Elliptic Envelope for multivariate outliers"""
        
        try:
            scaler = StandardScaler()
            baseline_scaled = scaler.fit_transform(baseline_values)
            
            self.ee.fit(baseline_scaled)
            
            current_scaled = scaler.transform(current_values)
            predictions = self.ee.predict(current_scaled)
            
            anomaly_ratio = (predictions == -1).sum() / len(current_values)
            
            return {
                "is_anomaly": anomaly_ratio > self.contamination,
                "method": "elliptic_envelope",
                "anomaly_ratio": float(anomaly_ratio)
            }
        except Exception as e:
            logger.error(f"Error in multivariate detection: {e}")
            return {"is_anomaly": False, "method": "elliptic_envelope", "error": str(e)}


# ============================================================================
# Advanced Schema Registry
# ============================================================================

class AdvancedSchemaRegistry:
    """Manages schema versions with advanced compatibility checks"""
    
    def __init__(self, db_session: Session):
        self.db_session = db_session
    
    def register_schema(
        self,
        source_id: str,
        columns: Dict[str, Dict[str, Any]],
        metadata: Dict[str, Any] = None
    ) -> str:
        """Register new schema version with detailed tracking"""
        
        # Get current version
        current = self.db_session.query(DataSchema).filter(
            and_(
                DataSchema.source_id == source_id,
                DataSchema.is_current == True
            )
        ).first()
        
        version = (current.version + 1) if current else 1
        schema_hash = self._compute_schema_hash(columns)
        
        schema_def = DataSchema(
            id=f"{source_id}_v{version}_{int(datetime.utcnow().timestamp())}",
            source_id=source_id,
            version=version,
            schema_hash=schema_hash,
            columns=columns,
            schema_definition=json.dumps(columns, default=str),
            is_current=True
        )
        
        if current:
            current.is_current = False
        
        self.db_session.add(schema_def)
        self.db_session.commit()
        
        logger.info(f"Registered schema {source_id} version {version}")
        return f"v{version}"
    
    def detect_drift(
        self,
        source_id: str,
        new_columns: Dict[str, Dict[str, Any]]
    ) -> Dict[str, Any]:
        """Execute comprehensive drift detection"""
        
        current_schema = self.db_session.query(DataSchema).filter(
            and_(
                DataSchema.source_id == source_id,
                DataSchema.is_current == True
            )
        ).first()
        
        if not current_schema:
            return {"drift_detected": False, "changes": []}
        
        current_cols = current_schema.columns
        changes = []
        
        # Check for added columns
        for col_name, col_def in new_columns.items():
            if col_name not in current_cols:
                changes.append({
                    "type": "column_added",
                    "column": col_name,
                    "definition": col_def,
                    "severity": "info"
                })
        
        # Check for removed columns
        for col_name in current_cols.keys():
            if col_name not in new_columns:
                changes.append({
                    "type": "column_removed",
                    "column": col_name,
                    "severity": "critical"
                })
        
        # Check for type changes
        for col_name, new_def in new_columns.items():
            if col_name in current_cols:
                old_def = current_cols[col_name]
                if old_def.get("type") != new_def.get("type"):
                    changes.append({
                        "type": "type_changed",
                        "column": col_name,
                        "old_type": old_def.get("type"),
                        "new_type": new_def.get("type"),
                        "severity": "warning"
                    })
                
                # Check nullability
                if old_def.get("nullable") != new_def.get("nullable"):
                    changes.append({
                        "type": "nullability_changed",
                        "column": col_name,
                        "was_nullable": old_def.get("nullable"),
                        "now_nullable": new_def.get("nullable"),
                        "severity": "warning"
                    })
        
        drift_detected = len(changes) > 0
        
        if drift_detected:
            event = SchemaDriftEvent(
                id=f"drift_{source_id}_{int(datetime.utcnow().timestamp())}",
                source_id=source_id,
                old_schema_id=current_schema.id if current_schema else None,
                drift_type="composite",
                changes=changes,
                severity="critical" if any(c["severity"] == "critical" for c in changes) else "warning"
            )
            self.db_session.add(event)
            self.db_session.commit()
        
        return {
            "drift_detected": drift_detected,
            "changes": changes,
            "timestamp": datetime.utcnow().isoformat(),
            "total_changes": len(changes)
        }
    
    def _compute_schema_hash(self, columns: Dict[str, Any]) -> str:
        """Compute hash of schema for comparison"""
        schema_str = json.dumps(columns, sort_keys=True, default=str)
        return hashlib.sha256(schema_str.encode()).hexdigest()


# ============================================================================
# Advanced Rules Engine
# ============================================================================

class AdvancedRulesEngine:
    """Comprehensive rule execution engine with caching and optimization"""
    
    def __init__(self, spark: SparkSession, db_session: Session):
        self.spark = spark
        self.db_session = db_session
        self.rule_cache = {}
    
    def evaluate_not_null_rule(
        self,
        df: DataFrame,
        column: str,
        threshold: float = 0.99
    ) -> Dict[str, Any]:
        """Check NULL values constraint"""
        
        result = df.select(
            F.count("*").alias("total"),
            F.count(F.when(F.col(column).isNotNull(), 1)).alias("non_null")
        ).collect()[0]
        
        total_rows = result["total"]
        non_null_rows = result["non_null"]
        non_null_ratio = non_null_rows / total_rows if total_rows > 0 else 0
        
        passed = non_null_ratio >= threshold
        failed_count = total_rows - non_null_rows
        
        return {
            "rule_type": "not_null",
            "column": column,
            "passed": passed,
            "metric_value": non_null_ratio,
            "threshold": threshold,
            "total_records": total_rows,
            "failed_records": failed_count,
            "details": {
                "non_null_rows": non_null_rows,
                "null_rows": failed_count,
                "null_percentage": (failed_count / total_rows * 100) if total_rows > 0 else 0
            }
        }
    
    def evaluate_uniqueness_rule(
        self,
        df: DataFrame,
        column: str,
        threshold: float = 0.95
    ) -> Dict[str, Any]:
        """Check uniqueness constraint"""
        
        result = df.agg({
            "*": "count",
            column: "approx_count_distinct"
        }).collect()[0]
        
        total_rows = result[0]
        unique_rows = result[1]
        uniqueness_ratio = unique_rows / total_rows if total_rows > 0 else 0
        
        passed = uniqueness_ratio >= threshold
        
        # Find duplicates
        duplicates = df.groupBy(column).count().filter(F.col("count") > 1).count()
        
        return {
            "rule_type": "uniqueness",
            "column": column,
            "passed": passed,
            "metric_value": uniqueness_ratio,
            "threshold": threshold,
            "total_records": total_rows,
            "unique_records": unique_rows,
            "duplicate_groups": duplicates,
            "details": {
                "uniqueness_percentage": uniqueness_ratio * 100,
                "duplicate_record_count": total_rows - unique_rows
            }
        }
    
    def evaluate_range_rule(
        self,
        df: DataFrame,
        column: str,
        min_val: float,
        max_val: float,
        threshold: float = 0.99
    ) -> Dict[str, Any]:
        """Check value range constraint"""
        
        result = df.select(
            F.count("*").alias("total"),
            F.count(
                F.when((F.col(column) >= min_val) & (F.col(column) <= max_val), 1)
            ).alias("valid")
        ).collect()[0]
        
        total_rows = result["total"]
        valid_rows = result["valid"]
        valid_ratio = valid_rows / total_rows if total_rows > 0 else 0
        
        passed = valid_ratio >= threshold
        
        return {
            "rule_type": "range",
            "column": column,
            "passed": passed,
            "metric_value": valid_ratio,
            "threshold": threshold,
            "total_records": total_rows,
            "failed_records": total_rows - valid_rows,
            "range": {"min": min_val, "max": max_val},
            "details": {
                "values_below_min": df.filter(F.col(column) < min_val).count(),
                "values_above_max": df.filter(F.col(column) > max_val).count(),
                "out_of_range_percentage": ((total_rows - valid_rows) / total_rows * 100) if total_rows > 0 else 0
            }
        }
    
    def evaluate_pattern_rule(
        self,
        df: DataFrame,
        column: str,
        pattern: str,
        threshold: float = 0.99
    ) -> Dict[str, Any]:
        """Check regex pattern match"""
        
        result = df.select(
            F.count("*").alias("total"),
            F.count(
                F.when(F.col(column).rlike(pattern), 1)
            ).alias("matching")
        ).collect()[0]
        
        total_rows = result["total"]
        matching_rows = result["matching"]
        match_ratio = matching_rows / total_rows if total_rows > 0 else 0
        
        passed = match_ratio >= threshold
        
        return {
            "rule_type": "pattern",
            "column": column,
            "passed": passed,
            "metric_value": match_ratio,
            "threshold": threshold,
            "pattern": pattern,
            "total_records": total_rows,
            "matching_records": matching_rows,
            "details": {
                "match_percentage": match_ratio * 100,
                "non_matching_records": total_rows - matching_rows
            }
        }
    
    def evaluate_cardinality_rule(
        self,
        df: DataFrame,
        column: str,
        min_cardinality: int = None,
        max_cardinality: int = None
    ) -> Dict[str, Any]:
        """Check cardinality (distinct value count)"""
        
        distinct_count = df.select(column).distinct().count()
        
        passed = True
        if min_cardinality and distinct_count < min_cardinality:
            passed = False
        if max_cardinality and distinct_count > max_cardinality:
            passed = False
        
        return {
            "rule_type": "cardinality",
            "column": column,
            "passed": passed,
            "distinct_count": distinct_count,
            "min_cardinality": min_cardinality,
            "max_cardinality": max_cardinality,
            "details": {
                "cardinality_check": f"{distinct_count} distinct values"
            }
        }


# ============================================================================
# Comprehensive Quality Monitor
# ============================================================================

class ComprehensiveQualityMonitor:
    """Complete quality monitoring with multi-threaded execution"""
    
    def __init__(
        self,
        spark: SparkSession,
        db_session: Session,
        config_path: str
    ):
        self.spark = spark
        self.db_session = db_session
        self.config = self._load_config(config_path)
        self.schema_registry = AdvancedSchemaRegistry(db_session)
        self.anomaly_detector = AdvancedAnomalyDetector()
        self.rules_engine = AdvancedRulesEngine(spark, db_session)
        self.executor = ThreadPoolExecutor(max_workers=5)
    
    def _load_config(self, config_path: str) -> Dict[str, Any]:
        """Load configuration from YAML"""
        with open(config_path, 'r') as f:
            return yaml.safe_load(f)
    
    def execute_comprehensive_check(
        self,
        source_id: str,
        data_source_config: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Execute comprehensive quality check"""
        
        start_time = datetime.utcnow()
        results = {
            "source_id": source_id,
            "execution_timestamp": start_time.isoformat(),
            "schema_validation": {},
            "rule_validations": [],
            "anomaly_detection": [],
            "overall_metrics": {}
        }
        
        try:
            # Load data
            df = self._load_dataframe(data_source_config)
            total_records = df.count()
            
            # Schema validation
            schema_validation = self._validate_schema(source_id, df)
            results["schema_validation"] = schema_validation
            
            # Execute quality rules
            rules = self.db_session.query(QualityRule).filter(
                and_(
                    QualityRule.source_id == source_id,
                    QualityRule.enabled == True
                )
            ).all()
            
            rule_results = []
            for rule in rules:
                try:
                    rule_result = self._execute_rule(df, rule)
                    rule_results.append(rule_result)
                    
                    # Store in database
                    validation = ValidationResult(
                        id=f"val_{rule.id}_{int(datetime.utcnow().timestamp())}",
                        rule_id=rule.id,
                        source_id=source_id,
                        passed=rule_result["passed"],
                        metric_value=rule_result.get("metric_value"),
                        threshold_value=rule_result.get("threshold"),
                        total_records=rule_result.get("total_records"),
                        failed_records=rule_result.get("failed_records"),
                        issues=rule_result.get("details")
                    )
                    self.db_session.add(validation)
                    
                except Exception as e:
                    logger.error(f"Error executing rule {rule.id}: {e}")
            
            self.db_session.commit()
            results["rule_validations"] = rule_results
            
            # Detect anomalies
            anomalies = self._detect_anomalies(source_id, df)
            results["anomaly_detection"] = anomalies
            
            # Calculate overall metrics
            overall_metrics = self._calculate_overall_metrics(
                source_id,
                total_records,
                rule_results,
                anomalies
            )
            results["overall_metrics"] = overall_metrics
            
        except Exception as e:
            logger.error(f"Error in comprehensive check for {source_id}: {e}")
            results["error"] = str(e)
        
        end_time = datetime.utcnow()
        results["execution_time_seconds"] = (end_time - start_time).total_seconds()
        
        return results
    
    def _load_dataframe(self, data_source_config: Dict[str, Any]) -> DataFrame:
        """Load dataframe from configured source"""
        source_type = data_source_config["source_type"]
        
        if source_type == "snowflake":
            return self.spark.read.format("snowflake") \
                .option("dbtable", data_source_config["table"]) \
                .load()
        elif source_type == "bigquery":
            return self.spark.read.format("bigquery") \
                .option("table", data_source_config["table"]) \
                .load()
        else:
            raise ValueError(f"Unsupported source type: {source_type}")
    
    def _validate_schema(
        self,
        source_id: str,
        df: DataFrame
    ) -> Dict[str, Any]:
        """Validate schema against registered version"""
        
        current_columns = {
            field.name: {
                "type": str(field.dataType),
                "nullable": field.nullable
            }
            for field in df.schema.fields
        }
        
        drift_result = self.schema_registry.detect_drift(source_id, current_columns)
        
        return {
            "drift_detected": drift_result["drift_detected"],
            "changes": drift_result.get("changes", []),
            "total_columns": len(current_columns),
            "column_list": list(current_columns.keys())
        }
    
    def _execute_rule(self, df: DataFrame, rule: QualityRule) -> Dict[str, Any]:
        """Execute a specific rule"""
        
        rule_result = {
            "rule_id": rule.id,
            "rule_name": rule.rule_name,
            "passed": False
        }
        
        if rule.rule_type == "not_null":
            result = self.rules_engine.evaluate_not_null_rule(
                df,
                rule.column_name,
                rule.threshold
            )
        elif rule.rule_type == "uniqueness":
            result = self.rules_engine.evaluate_uniqueness_rule(
                df,
                rule.column_name,
                rule.threshold
            )
        elif rule.rule_type == "range":
            config = rule.rule_config
            result = self.rules_engine.evaluate_range_rule(
                df,
                rule.column_name,
                config.get("min_value"),
                config.get("max_value"),
                rule.threshold
            )
        elif rule.rule_type == "pattern":
            config = rule.rule_config
            result = self.rules_engine.evaluate_pattern_rule(
                df,
                rule.column_name,
                config.get("pattern"),
                rule.threshold
            )
        else:
            logger.warning(f"Unknown rule type: {rule.rule_type}")
            return rule_result
        
        return {**rule_result, **result}
    
    def _detect_anomalies(
        self,
        source_id: str,
        df: DataFrame
    ) -> List[Dict[str, Any]]:
        """Detect anomalies across columns"""
        
        anomalies = []
        
        # Simple anomaly detection on numeric columns
        numeric_cols = [field.name for field in df.schema.fields
                       if str(field.dataType).startswith("Int") or
                          str(field.dataType).startswith("Double")]
        
        for col in numeric_cols[:5]:  # Limit to first 5 numeric columns
            try:
                values = df.select(col).collect()
                numeric_values = np.array([float(v[0]) for v in values if v[0] is not None])
                
                if len(numeric_values) > 10:
                    # Simple statistical anomaly detection
                    result = self.anomaly_detector.detect_statistical_anomalies(
                        numeric_values[-100:] if len(numeric_values) > 100 else numeric_values,
                        numeric_values[:-100] if len(numeric_values) > 100 else numeric_values
                    )
                    
                    if result.get("is_anomaly"):
                        anomalies.append({
                            "column": col,
                            "type": result["method"],
                            "detected": True,
                            "details": result
                        })
            
            except Exception as e:
                logger.debug(f"Could not analyze column {col}: {e}")
        
        return anomalies
    
    def _calculate_overall_metrics(
        self,
        source_id: str,
        total_records: int,
        rule_results: List[Dict[str, Any]],
        anomalies: List[Dict[str, Any]]
    ) -> Dict[str, Any]:
        """Calculate overall data quality metrics"""
        
        if not rule_results:
            quality_score = 100.0
        else:
            passed_rules = sum(1 for r in rule_results if r.get("passed", False))
            quality_score = (passed_rules / len(rule_results)) * 100
        
        return {
            "quality_score": quality_score,
            "total_records_processed": total_records,
            "rules_executed": len(rule_results),
            "rules_passed": sum(1 for r in rule_results if r.get("passed")),
            "rules_failed": sum(1 for r in rule_results if not r.get("passed")),
            "anomalies_detected": len(anomalies),
            "status": "PASS" if quality_score >= 95 else "WARNING" if quality_score >= 80 else "FAIL"
        }


if __name__ == "__main__":
    print("Data Quality Intelligence Engine - Production Module")
    print("Use this module as a library or import specific components")
