# Image for the Spark jobs: train_model.py (trainer) and stream_processor.py (consumer)
FROM python:3.11-slim-bookworm

# Spark runs on Java (the setup guide installs OpenJDK 17)
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY spark/requirements.txt /app/spark/requirements.txt
RUN pip install --no-cache-dir -r /app/spark/requirements.txt

# Download the Spark-Kafka connector once at build time (the video downloads
# it when the consumer notebook starts), so containers start fast.
ARG KAFKA_PACKAGE=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7
RUN python -c "from pyspark.sql import SparkSession; \
SparkSession.builder.master('local[1]').config('spark.jars.packages', '${KAFKA_PACKAGE}').getOrCreate().stop()"

COPY common /app/common
COPY spark /app/spark
COPY tests /app/tests

ENV PYTHONPATH=/app:/app/spark \
    PYSPARK_PYTHON=python3 \
    PYTHONUNBUFFERED=1 \
    MODEL_ROOT=/app/models
WORKDIR /app/spark
CMD ["python", "stream_processor.py"]
