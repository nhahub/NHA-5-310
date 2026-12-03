FROM python:3.11-slim
RUN pip install --no-cache-dir --default-timeout=120 --retries 10 psycopg2-binary
WORKDIR /app