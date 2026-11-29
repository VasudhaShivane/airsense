# API image (also what Cloud Run builds). Small: no Spark, no Java.
FROM python:3.11-slim
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app/src
WORKDIR /app
COPY requirements-api.txt .
RUN pip install --no-cache-dir -r requirements-api.txt
COPY src ./src
COPY config ./config
RUN useradd -m appuser
USER appuser
# Cloud Run injects $PORT; locally it defaults to 8000
CMD ["sh", "-c", "exec uvicorn airsense.api.main:app --host 0.0.0.0 --port ${PORT:-8000}"]
