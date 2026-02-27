"""
Database setup and migrations for Data Quality Intelligence Engine
"""

import os
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker, Session
from sqlalchemy.pool import StaticPool
import logging

logger = logging.getLogger(__name__)


class DatabaseConfig:
    """Database configuration"""
    
    def __init__(self, db_url: str = None):
        self.db_url = db_url or os.getenv(
            "QUALITY_ENGINE_DB_URL",
            "postgresql://user:password@localhost:5432/data_quality_engine"
        )
        self.engine = None
        self.SessionLocal = None
    
    def init_db(self):
        """Initialize database connection"""
        
        if self.db_url.startswith("sqlite"):
            # For SQLite (testing)
            self.engine = create_engine(
                self.db_url,
                connect_args={"check_same_thread": False},
                poolclass=StaticPool
            )
        else:
            # For PostgreSQL/MySQL
            self.engine = create_engine(
                self.db_url,
                pool_pre_ping=True,
                pool_recycle=3600,
                echo=False
            )
        
        # Import models
        from quality_engine_advanced import Base
        
        # Create tables
        Base.metadata.create_all(bind=self.engine)
        
        self.SessionLocal = sessionmaker(
            autocommit=False,
            autoflush=False,
            bind=self.engine
        )
        
        logger.info(f"Database initialized: {self.db_url}")
        return self.engine
    
    def get_session(self) -> Session:
        """Get new database session"""
        if self.SessionLocal is None:
            self.init_db()
        return self.SessionLocal()
    
    def verify_connection(self) -> bool:
        """Verify database connection"""
        try:
            session = self.get_session()
            session.execute("SELECT 1")
            session.close()
            logger.info("Database connection verified")
            return True
        except Exception as e:
            logger.error(f"Database connection failed: {e}")
            return False


class DatabaseMigrations:
    """Handle database schema migrations"""
    
    @staticmethod
    def create_initial_schema(session: Session):
        """Create initial database schema"""
        
        from quality_engine_advanced import Base
        
        Base.metadata.create_all(bind=session.bind)
        logger.info("Initial schema created")
    
    @staticmethod
    def add_indexes(session: Session):
        """Add database indexes for performance"""
        
        index_statements = [
            "CREATE INDEX IF NOT EXISTS idx_vr_source_time ON validation_results(source_id, execution_timestamp);",
            "CREATE INDEX IF NOT EXISTS idx_vr_rule_time ON validation_results(rule_id, execution_timestamp);",
            "CREATE INDEX IF NOT EXISTS idx_ae_source_col ON anomaly_events(source_id, column_name, detected_at);",
            "CREATE INDEX IF NOT EXISTS idx_sde_source ON schema_drift_events(source_id, detected_at);",
            "CREATE INDEX IF NOT EXISTS idx_ds_active ON data_sources(is_active);",
        ]
        
        for stmt in index_statements:
            try:
                session.execute(stmt)
                session.commit()
                logger.info(f"Index created: {stmt[:50]}...")
            except Exception as e:
                logger.debug(f"Index may already exist: {e}")
    
    @staticmethod
    def add_partitions(session: Session):
        """Create partitions for large tables"""
        
        partition_statements = [
            """
            CREATE TABLE IF NOT EXISTS validation_results_2024_q1 PARTITION OF validation_results
            FOR VALUES FROM ('2024-01-01') TO ('2024-04-01');
            """,
            """
            CREATE TABLE IF NOT EXISTS validation_results_2024_q2 PARTITION OF validation_results
            FOR VALUES FROM ('2024-04-01') TO ('2024-07-01');
            """
        ]
        
        for stmt in partition_statements:
            try:
                session.execute(stmt)
                session.commit()
                logger.info("Partition created")
            except Exception as e:
                logger.debug(f"Partition may already exist: {e}")


def get_db_session():
    """Dependency injection for database session"""
    db_config = DatabaseConfig()
    session = db_config.get_session()
    try:
        yield session
    finally:
        session.close()


if __name__ == "__main__":
    db = DatabaseConfig()
    db.init_db()
    print("Database initialized successfully")
