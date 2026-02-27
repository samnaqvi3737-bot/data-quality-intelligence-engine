# Multi-stage Dockerfile for Data Quality Intelligence Engine
FROM python:3.11-slim as base

WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    postgresql-client \
    git \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Production image
FROM base as production

COPY quality_engine_advanced.py .
COPY database.py .
COPY api_advanced.py .
COPY config_manager.py .
COPY config/ config/

ENV ENVIRONMENT=production
ENV PYTHONUNBUFFERED=1

EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:8000/api/v2/health || exit 1

CMD ["uvicorn", "api_advanced:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "4"]

# Development image
FROM base as development

RUN pip install --no-cache-dir pytest pytest-cov pytest-asyncio black flake8 mypy

COPY . .

ENV ENVIRONMENT=development
ENV PYTHONUNBUFFERED=1

EXPOSE 8000 8888
CMD ["uvicorn", "api_advanced:app", "--host", "0.0.0.0", "--port", "8000", "--reload"]
