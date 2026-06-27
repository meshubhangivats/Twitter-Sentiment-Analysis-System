FROM python:3.11-slim

WORKDIR /app

# Install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && \
    python -m textblob.download_corpora

# Copy application code
COPY config.py .
COPY utils/ utils/
COPY producer/ producer/
COPY consumer/ consumer/
COPY storage/ storage/
COPY dashboard/ dashboard/

# Create data directory
RUN mkdir -p /app/data

ENV PYTHONUNBUFFERED=1
