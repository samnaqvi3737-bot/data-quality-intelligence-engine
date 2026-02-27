"""
Comprehensive REST API for Data Quality Intelligence Engine
"""

from fastapi import FastAPI, HTTPException, Depends, Query, Path
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, validator
from typing import List, Dict, Any, Optional
from datetime import datetime, timedelta
import logging
from enum import Enum

from database import DatabaseConfig, get_db_session
from quality_engine_advanced import (
    DataSource, QualityRule, ValidationResult, SchemaDriftEvent,
    AnomalyEvent, ComprehensiveQualityMonitor, RuleType
)
from sqlalchemy.orm import Session
from sqlalchemy import and_, or_, desc

logger = logging.getLogger(__name__)

app = FastAPI(
    title="Data Quality Intelligence Engine API",
    description="Production-grade data quality monitoring and validation",
    version="2.0.0",
    docs_url="/api/docs",
    openapi_url="/api/openapi.json"
)

# ============================================================================
# Pydantic Request/Response Models
# ============================================================================

class DataSourceCreate(BaseModel):
    """Request model for creating data source"""
    name: str = Field(..., min_length=1, max_length=255)
    source_type: str = Field(..., regex="^(snowflake|bigquery|delta|redshift)$")
    connection_string: str
    schema_name: str
    table_name: str
    owner_team: str
    description: Optional[str] = None


class DataSourceResponse(BaseModel):
    """Response model for data source"""
    id: str
    name: str
    source_type: str
    schema_name: str
    table_name: str
    owner_team: str
    is_active: bool
    created_at: datetime
    
    class Config:
        from_attributes = True


class QualityRuleCreate(BaseModel):
    """Request model for creating quality rule"""
    source_id: str
    rule_name: str
    rule_type: str
    column_name: Optional[str] = None
    rule_config: Dict[str, Any]
    threshold: float = Field(default=0.95, ge=0.0, le=1.0)
    execution_frequency: str = "daily"


class ValidationResultResponse(BaseModel):
    """Response model for validation result"""
    rule_id: str
    rule_name: str
    source_id: str
    passed: bool
    metric_value: Optional[float]
    threshold_value: Optional[float]
    execution_timestamp: datetime
    failed_records: Optional[int]
    total_records: Optional[int]
    
    class Config:
        from_attributes = True


class ComprehensiveCheckRequest(BaseModel):
    """Request model for comprehensive quality check"""
    source_id: str
    data_source_config: Dict[str, Any]


class QualityMetricsResponse(BaseModel):
    """Quality metrics response"""
    source_id: str
    quality_score: float
    rules_executed: int
    rules_passed: int
    rules_failed: int
    anomalies_detected: int
    status: str
    total_records_processed: int


class DriftEventResponse(BaseModel):
    """Schema drift event response"""
    id: str
    source_id: str
    drift_type: str
    changes: List[Dict[str, Any]]
    severity: str
    detected_at: datetime
    resolved: bool


class AnomalyEventResponse(BaseModel):
    """Anomaly event response"""
    id: str
    source_id: str
    column_name: str
    anomaly_type: str
    anomaly_score: float
    detected_at: datetime
    resolved: bool
    details: Optional[Dict[str, Any]]


class HealthCheckResponse(BaseModel):
    """Health check response"""
    status: str
    database_connected: bool
    timestamp: datetime
    uptime_seconds: float


# ============================================================================
# API Endpoints - Data Sources
# ============================================================================

@app.post("/api/v2/sources", response_model=DataSourceResponse)
async def create_data_source(
    source: DataSourceCreate,
    db: Session = Depends(get_db_session)
):
    """Create new monitored data source"""
    
    try:
        # Check if source already exists
        existing = db.query(DataSource).filter(
            DataSource.name == source.name
        ).first()
        
        if existing:
            raise HTTPException(
                status_code=409,
                detail=f"Data source '{source.name}' already exists"
            )
        
        new_source = DataSource(
            id=f"src_{source.name.lower().replace(' ', '_')}_{int(datetime.utcnow().timestamp())}",
            name=source.name,
            source_type=source.source_type,
            connection_string=source.connection_string,
            schema_name=source.schema_name,
            table_name=source.table_name,
            owner_team=source.owner_team,
            description=source.description
        )
        
        db.add(new_source)
        db.commit()
        db.refresh(new_source)
        
        logger.info(f"Created data source: {new_source.id}")
        return new_source
    
    except Exception as e:
        db.rollback()
        logger.error(f"Error creating data source: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/v2/sources", response_model=List[DataSourceResponse])
async def list_data_sources(
    active_only: bool = Query(True),
    owner_team: Optional[str] = Query(None),
    db: Session = Depends(get_db_session)
):
    """List monitored data sources"""
    
    try:
        query = db.query(DataSource)
        
        if active_only:
            query = query.filter(DataSource.is_active == True)
        
        if owner_team:
            query = query.filter(DataSource.owner_team == owner_team)
        
        sources = query.all()
        return sources
    
    except Exception as e:
        logger.error(f"Error listing data sources: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/v2/sources/{source_id}", response_model=DataSourceResponse)
async def get_data_source(
    source_id: str = Path(...),
    db: Session = Depends(get_db_session)
):
    """Get specific data source details"""
    
    try:
        source = db.query(DataSource).filter(
            DataSource.id == source_id
        ).first()
        
        if not source:
            raise HTTPException(status_code=404, detail="Data source not found")
        
        return source
    
    except Exception as e:
        logger.error(f"Error retrieving data source: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# ============================================================================
# API Endpoints - Quality Rules
# ============================================================================

@app.post("/api/v2/rules", response_model=Dict[str, Any])
async def create_quality_rule(
    rule: QualityRuleCreate,
    db: Session = Depends(get_db_session)
):
    """Create new quality rule"""
    
    try:
        # Verify source exists
        source = db.query(DataSource).filter(
            DataSource.id == rule.source_id
        ).first()
        
        if not source:
            raise HTTPException(status_code=404, detail="Data source not found")
        
        new_rule = QualityRule(
            id=f"rule_{rule.source_id}_{int(datetime.utcnow().timestamp())}",
            source_id=rule.source_id,
            rule_name=rule.rule_name,
            rule_type=rule.rule_type,
            column_name=rule.column_name,
            rule_config=rule.rule_config,
            threshold=rule.threshold,
            execution_frequency=rule.execution_frequency
        )
        
        db.add(new_rule)
        db.commit()
        
        logger.info(f"Created quality rule: {new_rule.id}")
        
        return {
            "id": new_rule.id,
            "source_id": new_rule.source_id,
            "rule_name": new_rule.rule_name,
            "status": "created"
        }
    
    except Exception as e:
        db.rollback()
        logger.error(f"Error creating rule: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/v2/rules", response_model=List[Dict[str, Any]])
async def list_quality_rules(
    source_id: Optional[str] = Query(None),
    enabled_only: bool = Query(True),
    db: Session = Depends(get_db_session)
):
    """List quality rules"""
    
    try:
        query = db.query(QualityRule)
        
        if source_id:
            query = query.filter(QualityRule.source_id == source_id)
        
        if enabled_only:
            query = query.filter(QualityRule.enabled == True)
        
        rules = query.all()
        
        return [
            {
                "id": r.id,
                "source_id": r.source_id,
                "rule_name": r.rule_name,
                "rule_type": r.rule_type,
                "threshold": r.threshold,
                "enabled": r.enabled,
                "created_at": r.created_at
            }
            for r in rules
        ]
    
    except Exception as e:
        logger.error(f"Error listing rules: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# ============================================================================
# API Endpoints - Validation Results & Monitoring
# ============================================================================

@app.post("/api/v2/validate", response_model=Dict[str, Any])
async def run_validation(
    request: ComprehensiveCheckRequest,
    db: Session = Depends(get_db_session)
):
    """Trigger comprehensive quality check"""
    
    try:
        from pyspark.sql import SparkSession
        
        spark = SparkSession.builder.appName("QualityCheck").getOrCreate()
        monitor = ComprehensiveQualityMonitor(
            spark=spark,
            db_session=db,
            config_path="config/rules.yaml"
        )
        
        results = monitor.execute_comprehensive_check(
            source_id=request.source_id,
            data_source_config=request.data_source_config
        )
        
        logger.info(f"Validation completed for {request.source_id}")
        
        return results
    
    except Exception as e:
        logger.error(f"Error running validation: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/v2/validation-history", response_model=List[ValidationResultResponse])
async def get_validation_history(
    source_id: str = Query(...),
    hours: int = Query(24, ge=1, le=720),
    failed_only: bool = Query(False),
    db: Session = Depends(get_db_session)
):
    """Get validation history for source"""
    
    try:
        cutoff_time = datetime.utcnow() - timedelta(hours=hours)
        
        query = db.query(ValidationResult).filter(
            and_(
                ValidationResult.source_id == source_id,
                ValidationResult.execution_timestamp >= cutoff_time
            )
        )
        
        if failed_only:
            query = query.filter(ValidationResult.passed == False)
        
        results = query.order_by(
            desc(ValidationResult.execution_timestamp)
        ).limit(100).all()
        
        return results
    
    except Exception as e:
        logger.error(f"Error retrieving validation history: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/v2/quality-metrics", response_model=QualityMetricsResponse)
async def get_quality_metrics(
    source_id: str = Query(...),
    days: int = Query(7, ge=1, le=90),
    db: Session = Depends(get_db_session)
):
    """Get quality metrics for source"""
    
    try:
        cutoff_time = datetime.utcnow() - timedelta(days=days)
        
        results = db.query(ValidationResult).filter(
            and_(
                ValidationResult.source_id == source_id,
                ValidationResult.execution_timestamp >= cutoff_time
            )
        ).all()
        
        if not results:
            raise HTTPException(status_code=404, detail="No validation data found")
        
        total_validations = len(results)
        passed_validations = sum(1 for r in results if r.passed)
        failed_validations = total_validations - passed_validations
        
        quality_score = (passed_validations / total_validations * 100) if total_validations > 0 else 0
        
        return QualityMetricsResponse(
            source_id=source_id,
            quality_score=quality_score,
            rules_executed=total_validations,
            rules_passed=passed_validations,
            rules_failed=failed_validations,
            anomalies_detected=0,
            status="PASS" if quality_score >= 95 else "WARNING" if quality_score >= 80 else "FAIL",
            total_records_processed=0
        )
    
    except Exception as e:
        logger.error(f"Error getting quality metrics: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# ============================================================================
# API Endpoints - Drift & Anomaly Detection
# ============================================================================

@app.get("/api/v2/schema-drifts", response_model=List[DriftEventResponse])
async def get_schema_drifts(
    source_id: str = Query(...),
    unresolved_only: bool = Query(True),
    db: Session = Depends(get_db_session)
):
    """Get schema drift events"""
    
    try:
        query = db.query(SchemaDriftEvent).filter(
            SchemaDriftEvent.source_id == source_id
        )
        
        if unresolved_only:
            query = query.filter(SchemaDriftEvent.resolved == False)
        
        events = query.order_by(
            desc(SchemaDriftEvent.detected_at)
        ).limit(50).all()
        
        return events
    
    except Exception as e:
        logger.error(f"Error retrieving schema drifts: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/v2/anomalies", response_model=List[AnomalyEventResponse])
async def get_anomalies(
    source_id: str = Query(...),
    hours: int = Query(24, ge=1, le=720),
    unresolved_only: bool = Query(True),
    db: Session = Depends(get_db_session)
):
    """Get detected anomalies"""
    
    try:
        cutoff_time = datetime.utcnow() - timedelta(hours=hours)
        
        query = db.query(AnomalyEvent).filter(
            and_(
                AnomalyEvent.source_id == source_id,
                AnomalyEvent.detected_at >= cutoff_time
            )
        )
        
        if unresolved_only:
            query = query.filter(AnomalyEvent.resolved == False)
        
        events = query.order_by(
            desc(AnomalyEvent.detected_at)
        ).limit(100).all()
        
        return events
    
    except Exception as e:
        logger.error(f"Error retrieving anomalies: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# ============================================================================
# API Endpoints - System Health
# ============================================================================

@app.get("/api/v2/health", response_model=HealthCheckResponse)
async def health_check(db: Session = Depends(get_db_session)):
    """Health check endpoint"""
    
    try:
        # Test database connection
        db.execute("SELECT 1")
        db_connected = True
    except:
        db_connected = False
    
    return HealthCheckResponse(
        status="healthy" if db_connected else "degraded",
        database_connected=db_connected,
        timestamp=datetime.utcnow(),
        uptime_seconds=0.0
    )


@app.get("/api/v2/status")
async def get_status():
    """Get API status"""
    
    return {
        "service": "Data Quality Intelligence Engine",
        "version": "2.0.0",
        "timestamp": datetime.utcnow().isoformat(),
        "endpoints": {
            "sources": "/api/v2/sources",
            "rules": "/api/v2/rules",
            "validation": "/api/v2/validate",
            "metrics": "/api/v2/quality-metrics",
            "health": "/api/v2/health",
            "docs": "/api/docs"
        }
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=8000,
        workers=2,
        log_level="info"
    )
