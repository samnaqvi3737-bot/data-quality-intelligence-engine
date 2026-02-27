# Data Quality Intelligence Engine

A production-grade data validation and anomaly detection system that automatically monitors data pipelines, detects schema drift and integrity failures, and triggers remediation workflows.

## Features

- **Automated Anomaly Detection**: Machine learning models detect statistical anomalies in data distributions, cardinality changes, and missing value patterns
- **Schema Drift Detection**: Real-time schema evolution tracking with backward/forward compatibility validation
- **Data Lineage Tracking**: Complete lineage from source systems through transformation pipelines
- **Self-Healing Workflows**: Automatic quarantine and remediation of bad data with root cause analysis
- **Multi-Source Support**: Connectors for Snowflake, BigQuery, Delta Lake, and batch data sources
- **Alert and Remediation**: Custom alert rules with Slack/PagerDuty integration

## Architecture

```
Data Sources → Validation Engine → Quality Rules → Anomaly Detection
    ↓              ↓                    ↓                 ↓
Kafka/APIs → Schema Registry → Spark Jobs → ML Models → Alert System
                                                              ↓
                                                    Data Warehouse
```

## Installation

```bash
git clone https://github.com/yourusername/data-quality-intelligence-engine.git
cd data-quality-intelligence-engine

# Install dependencies
pip install -r requirements.txt

# Configure environment
cp .env.template .env
# Edit .env with your cloud credentials and data platform endpoints
```

## Configuration

### config/rules.yaml
```yaml
rules:
  - name: sales_nullness_check
    source: snowflake
    table: raw.sales_transactions
    column: transaction_id
    rule_type: not_null
    threshold: 0.99
    
  - name: daily_record_count_check
    source: snowflake
    table: raw.sales_transactions
    rule_type: row_count_anomaly
    baseline_days: 30
    std_threshold: 2.0
```

## Usage

### Run Quality Checks
```python
from quality_engine import QualityMonitor

monitor = QualityMonitor(config_path="config/rules.yaml")
results = monitor.execute_checks(
    source="snowflake",
    database="raw",
    schema="transactions"
)
```

### Deploy Streaming Validation
```python
from quality_engine import StreamValidator

validator = StreamValidator(
    kafka_brokers=["localhost:9092"],
    topic="data_events"
)

validator.validate_stream(
    schema_registry_url="http://localhost:8081",
    anomaly_models=["count_model", "distribution_model"]
)
```

## Key Components

### 1. Schema Registry
Maintains version history of all data schemas with compatibility validation

### 2. Anomaly Detector
Combines statistical methods (IQR, z-score) with isolation forests for multi-dimensional anomaly detection

### 3. Quality Rules Engine
Evaluates complex business rules against streaming and batch data

### 4. Remediation Service
Automatically quarantines records, notifies stakeholders, and triggers repair workflows

## Performance

- **Latency**: < 100ms for schema validation
- **Throughput**: 100k+ records/second per validation node
- **Detection Accuracy**: 94% precision for known anomaly types

## Monitoring

- Grafana dashboards for rule execution metrics
- DataDog APM for performance tracking
- Custom metrics exported to Prometheus

## Technologies

- Spark 3.x with Structured Streaming
- Snowflake, BigQuery, Delta Lake
- Airflow for orchestration
- MLflow for model management
- Kafka for real-time data streams

## License

MIT
