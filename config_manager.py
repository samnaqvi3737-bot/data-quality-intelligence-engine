"""
Configuration management and utilities for Data Quality Engine
"""

import os
from typing import Dict, Any, Optional
from dataclasses import dataclass, asdict
import json
import logging
from enum import Enum
import yaml
from pathlib import Path

logger = logging.getLogger(__name__)


class Environment(Enum):
    """Deployment environments"""
    LOCAL = "local"
    DEVELOPMENT = "development"
    STAGING = "staging"
    PRODUCTION = "production"


@dataclass
class DatabaseSettings:
    """Database configuration"""
    url: str
    pool_size: int = 20
    max_overflow: int = 10
    pool_recycle: int = 3600
    echo: bool = False


@dataclass
class SparkSettings:
    """Spark configuration"""
    app_name: str = "DataQualityEngine"
    master: str = "local[*]"
    executor_memory: str = "4g"
    executor_cores: str = "4"
    driver_memory: str = "2g"
    partitions: int = 4


@dataclass
class AlertSettings:
    """Alert notification settings"""
    slack_webhook_url: Optional[str] = None
    email_enabled: bool = False
    email_smtp_server: Optional[str] = None
    email_from_address: Optional[str] = None
    pagerduty_key: Optional[str] = None
    alert_threshold_quality_score: float = 80.0


@dataclass
class MonitoringSettings:
    """Monitoring and observability settings"""
    prometheus_metrics_port: int = 9090
    export_metrics: bool = True
    logging_level: str = "INFO"
    enable_debug_logs: bool = False


@dataclass
class ValidationSettings:
    """Validation execution settings"""
    default_threshold: float = 0.95
    max_parallel_jobs: int = 5
    timeout_seconds: int = 300
    retry_attempts: int = 3
    default_frequency: str = "daily"


@dataclass
class AnomalySettings:
    """Anomaly detection settings"""
    contamination_ratio: float = 0.05
    z_score_threshold: float = 3.0
    enable_distribution_detection: bool = True
    enable_trend_detection: bool = True
    trend_window_size: int = 7


class ConfigManager:
    """Manages application configuration"""
    
    def __init__(
        self,
        env_file: Optional[str] = None,
        config_file: Optional[str] = None
    ):
        self.environment = self._load_environment()
        self.env_file = env_file or f".env.{self.environment.value}"
        self.config_file = config_file or "config/settings.yaml"
        self._load_env_file()
        self.settings = self._load_config()
    
    def _load_environment(self) -> Environment:
        """Load environment from ENV or default"""
        env_str = os.getenv("ENVIRONMENT", "development").lower()
        try:
            return Environment[env_str.upper()]
        except KeyError:
            return Environment.DEVELOPMENT
    
    def _load_env_file(self):
        """Load environment variables from .env file"""
        if os.path.exists(self.env_file):
            with open(self.env_file) as f:
                for line in f:
                    line = line.strip()
                    if line and not line.startswith("#") and "=" in line:
                        key, value = line.split("=", 1)
                        os.environ[key.strip()] = value.strip()
    
    def _load_config(self) -> Dict[str, Any]:
        """Load configuration"""
        config = {
            "environment": self.environment.value,
            "database": self._load_database_config(),
            "spark": self._load_spark_config(),
            "alerts": self._load_alert_config(),
            "monitoring": self._load_monitoring_config(),
            "validation": self._load_validation_config(),
            "anomaly": self._load_anomaly_config()
        }
        
        logger.info(f"Configuration loaded for {self.environment.value} environment")
        return config
    
    def _load_database_config(self) -> Dict[str, Any]:
        """Load database settings"""
        db_settings = DatabaseSettings(
            url=os.getenv(
                "DATABASE_URL",
                "postgresql://user:password@localhost:5432/data_quality_engine"
            ),
            pool_size=int(os.getenv("DB_POOL_SIZE", "20")),
            max_overflow=int(os.getenv("DB_MAX_OVERFLOW", "10")),
            echo=os.getenv("DB_ECHO", "false").lower() == "true"
        )
        return asdict(db_settings)
    
    def _load_spark_config(self) -> Dict[str, Any]:
        """Load Spark settings"""
        spark_settings = SparkSettings(
            master=os.getenv("SPARK_MASTER", "local[*]"),
            executor_memory=os.getenv("SPARK_EXECUTOR_MEMORY", "4g"),
            executor_cores=os.getenv("SPARK_EXECUTOR_CORES", "4"),
            driver_memory=os.getenv("SPARK_DRIVER_MEMORY", "2g"),
            partitions=int(os.getenv("SPARK_PARTITIONS", "4"))
        )
        return asdict(spark_settings)
    
    def _load_alert_config(self) -> Dict[str, Any]:
        """Load alert settings"""
        alert_settings = AlertSettings(
            slack_webhook_url=os.getenv("SLACK_WEBHOOK_URL"),
            email_enabled=os.getenv("EMAIL_ENABLED", "false").lower() == "true",
            email_smtp_server=os.getenv("EMAIL_SMTP_SERVER"),
            email_from_address=os.getenv("EMAIL_FROM_ADDRESS"),
            pagerduty_key=os.getenv("PAGERDUTY_KEY"),
            alert_threshold_quality_score=float(
                os.getenv("ALERT_THRESHOLD_QUALITY_SCORE", "80.0")
            )
        )
        return asdict(alert_settings)
    
    def _load_monitoring_config(self) -> Dict[str, Any]:
        """Load monitoring settings"""
        monitoring_settings = MonitoringSettings(
            prometheus_metrics_port=int(os.getenv("PROMETHEUS_PORT", "9090")),
            export_metrics=os.getenv("EXPORT_METRICS", "true").lower() == "true",
            logging_level=os.getenv("LOGGING_LEVEL", "INFO"),
            enable_debug_logs=os.getenv("DEBUG", "false").lower() == "true"
        )
        return asdict(monitoring_settings)
    
    def _load_validation_config(self) -> Dict[str, Any]:
        """Load validation settings"""
        validation_settings = ValidationSettings(
            default_threshold=float(os.getenv("DEFAULT_THRESHOLD", "0.95")),
            max_parallel_jobs=int(os.getenv("MAX_PARALLEL_JOBS", "5")),
            timeout_seconds=int(os.getenv("VALIDATION_TIMEOUT", "300")),
            retry_attempts=int(os.getenv("RETRY_ATTEMPTS", "3"))
        )
        return asdict(validation_settings)
    
    def _load_anomaly_config(self) -> Dict[str, Any]:
        """Load anomaly detection settings"""
        anomaly_settings = AnomalySettings(
            contamination_ratio=float(os.getenv("CONTAMINATION_RATIO", "0.05")),
            z_score_threshold=float(os.getenv("Z_SCORE_THRESHOLD", "3.0")),
            enable_distribution_detection=os.getenv(
                "ENABLE_DISTRIBUTION_DETECTION", "true"
            ).lower() == "true"
        )
        return asdict(anomaly_settings)
    
    def to_dict(self) -> Dict[str, Any]:
        """Export configuration as dictionary"""
        return self.settings
    
    def to_yaml(self) -> str:
        """Export configuration as YAML"""
        return yaml.dump(self.settings, default_flow_style=False)


class LoggingConfig:
    """Configure logging for the application"""
    
    @staticmethod
    def setup(
        level: str = "INFO",
        log_file: Optional[str] = None
    ):
        """Setup application logging"""
        
        logging_format = (
            "%(asctime)s - %(name)s - %(levelname)s - "
            "%(funcName)s:%(lineno)d - %(message)s"
        )
        
        logging.basicConfig(
            level=getattr(logging, level.upper()),
            format=logging_format,
            datefmt="%Y-%m-%d %H:%M:%S"
        )
        
        if log_file:
            file_handler = logging.FileHandler(log_file)
            file_handler.setFormatter(
                logging.Formatter(logging_format)
            )
            logging.getLogger().addHandler(file_handler)
        
        logger.info(f"Logging configured at level {level}")


class MetricsRegistry:
    """Registry for Prometheus metrics"""
    
    def __init__(self):
        self.metrics = {}
    
    def register_counter(self, name: str, description: str) -> Any:
        """Register counter metric"""
        from prometheus_client import Counter
        metric = Counter(name, description)
        self.metrics[name] = metric
        return metric
    
    def register_gauge(self, name: str, description: str) -> Any:
        """Register gauge metric"""
        from prometheus_client import Gauge
        metric = Gauge(name, description)
        self.metrics[name] = metric
        return metric
    
    def register_histogram(
        self,
        name: str,
        description: str,
        buckets: Optional[tuple] = None
    ) -> Any:
        """Register histogram metric"""
        from prometheus_client import Histogram
        if buckets:
            metric = Histogram(name, description, buckets=buckets)
        else:
            metric = Histogram(name, description)
        self.metrics[name] = metric
        return metric
    
    def get_metric(self, name: str) -> Optional[Any]:
        """Get registered metric"""
        return self.metrics.get(name)


class DataSourceHelper:
    """Helper utilities for data source operations"""
    
    @staticmethod
    def validate_connection_string(
        source_type: str,
        connection_string: str
    ) -> bool:
        """Validate connection string format"""
        
        if source_type == "snowflake":
            required_parts = ["account", "user", "password", "warehouse", "database"]
            return all(part in connection_string for part in required_parts)
        
        elif source_type == "bigquery":
            return "project_id" in connection_string
        
        elif source_type == "delta":
            return connection_string.startswith("s3://") or connection_string.startswith("abfss://")
        
        elif source_type == "redshift":
            return "host" in connection_string and "database" in connection_string
        
        return False
    
    @staticmethod
    def mask_connection_string(connection_string: str) -> str:
        """Mask sensitive information in connection string"""
        
        import re
        
        # Mask passwords
        connection_string = re.sub(
            r'password[=:][\w]*',
            'password=***',
            connection_string,
            flags=re.IGNORECASE
        )
        
        # Mask tokens
        connection_string = re.sub(
            r'token[=:][\w]*',
            'token=***',
            connection_string,
            flags=re.IGNORECASE
        )
        
        # Mask keys
        connection_string = re.sub(
            r'key[=:][\w]*',
            'key=***',
            connection_string,
            flags=re.IGNORECASE
        )
        
        return connection_string


class FileHelper:
    """File operations helper"""
    
    @staticmethod
    def ensure_directories(paths: list):
        """Ensure directories exist"""
        for path in paths:
            Path(path).mkdir(parents=True, exist_ok=True)
    
    @staticmethod
    def load_yaml_config(file_path: str) -> Dict[str, Any]:
        """Load YAML configuration"""
        with open(file_path, 'r') as f:
            return yaml.safe_load(f)
    
    @staticmethod
    def save_yaml_config(file_path: str, config: Dict[str, Any]):
        """Save configuration to YAML"""
        Path(file_path).parent.mkdir(parents=True, exist_ok=True)
        with open(file_path, 'w') as f:
            yaml.dump(config, f, default_flow_style=False)


if __name__ == "__main__":
    config_manager = ConfigManager()
    print(json.dumps(config_manager.to_dict(), indent=2, default=str))
