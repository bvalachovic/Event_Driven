# One image for all five Python services. Each service in docker-compose.yml
# runs the same image with a different uvicorn command. Simpler than five
# Dockerfiles, and it keeps the shared/ package importable everywhere.
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY shared/ ./shared/
COPY static/ ./static/
COPY api/ ./api/
COPY app_a/ ./app_a/
COPY app_b/ ./app_b/
COPY app_c/ ./app_c/
COPY notifier/ ./notifier/
