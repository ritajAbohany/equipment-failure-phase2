# Kafka producer: streams simulated equipment readings (Phase 1 simulator)
FROM python:3.11-slim-bookworm
WORKDIR /app
COPY producer/requirements.txt /app/producer/requirements.txt
RUN pip install --no-cache-dir -r /app/producer/requirements.txt
COPY common /app/common
COPY producer /app/producer
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
CMD ["python", "/app/producer/producer.py"]
