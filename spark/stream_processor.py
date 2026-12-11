"""Spark Structured Streaming consumer (the "Data Processing System").

Same steps as the consumer notebook in the Week 12 video:
    1. spark.readStream.format("kafka")       read messages from the topic
    2. from_json(col("value"), schema)          turn JSON text into columns
    3. PipelineModel.load(path)                 load the saved Spark ML model
    4. model.transform(df)                      predict on every micro-batch
    5. writeStream                              send the results out

The video wrote to the console. Here step 5 uses foreachBatch to add the
risk level, anomaly alerts and corrective action to every reading and save
the batch to MongoDB (the "Storage" box of the architecture). It still
prints a short summary of each batch to the console.
"""
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from pymongo import ASCENDING, DESCENDING, MongoClient
from pymongo.errors import BulkWriteError
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

from common.insights import enrich
from features import MESSAGE_SCHEMA, prepare_features

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "equipment-readings")
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "latest")
KAFKA_PACKAGE = os.getenv("KAFKA_PACKAGE", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo:27017")
MONGO_DB = os.getenv("MONGO_DB", "equipment_monitoring")
MODEL_ROOT = Path(os.getenv("MODEL_ROOT", "/app/models"))
MODEL_DIR = MODEL_ROOT / "equipment_failure_gbt"
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/app/checkpoints/equipment")
TRIGGER = os.getenv("TRIGGER_INTERVAL", "2 seconds")

OUTPUT_COLUMNS = ["message_id", "reading_id", "event_time", "kafka_timestamp", "group_id",
                  "temperature_c", "vibration_mm_s", "pressure_bar", "power_kw",
                  "humidity_pct", "load_pct", "hours_since_service", "recent_service",
                  "temperature_above_reference_c", "hour", "label",
                  "failure_probability", "prediction"]


def parse_messages(raw):
    """Kafka gives binary key/value columns. Cast value to text and parse the JSON."""
    return (raw.select(F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA).alias("data"),
                       F.col("timestamp").alias("kafka_timestamp"))
            .select("data.*", "kafka_timestamp")
            .filter(F.col("message_id").isNotNull()))


def score(parsed, model):
    """Phase 1 features -> Spark ML model -> failure probability."""
    predictions = model.transform(prepare_features(parsed))
    return (predictions
            .withColumn("failure_probability", vector_to_array("probability")[1])
            .select(*OUTPUT_COLUMNS))


def _to_mongo_value(value):
    """Convert pandas/numpy values to types MongoDB can store."""
    if value is None:
        return None
    if hasattr(value, "to_pydatetime"):          # pandas Timestamp
        return None if str(value) == "NaT" else value.to_pydatetime()
    if hasattr(value, "item"):                   # numpy number
        value = value.item()
    if isinstance(value, float) and value != value:   # NaN
        return None
    return value


def batch_to_documents(pdf, thresholds, processed_at=None):
    """Turn one micro-batch (pandas) into MongoDB documents with insights."""
    processed_at = processed_at or datetime.now(timezone.utc)
    documents = []
    for record in pdf.to_dict("records"):
        doc = {key: _to_mongo_value(value) for key, value in record.items()}
        doc["_id"] = doc.pop("message_id")
        doc["prediction"] = int(doc["prediction"])
        doc["processed_at"] = processed_at
        documents.append(enrich(doc, thresholds))
    return documents


def make_batch_writer(collection, thresholds):
    def write_batch(batch_df, batch_id):
        pdf = batch_df.toPandas()
        if pdf.empty:
            return
        documents = batch_to_documents(pdf, thresholds)
        try:
            collection.insert_many(documents, ordered=False)
        except BulkWriteError as error:          # duplicates after a restart are skipped
            print(f"Batch {batch_id}: skipped {len(error.details['writeErrors'])} duplicates")
        high = sum(doc["risk_level"] == "HIGH" for doc in documents)
        medium = sum(doc["risk_level"] == "MEDIUM" for doc in documents)
        anomalies = sum(doc["is_anomaly"] for doc in documents)
        print(f"Batch {batch_id}: {len(documents)} readings saved | HIGH {high} | "
              f"MEDIUM {medium} | anomalies {anomalies}", flush=True)
    return write_batch


def setup_mongo(metrics, thresholds):
    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]
    predictions = db["predictions"]
    predictions.create_index([("processed_at", DESCENDING)])
    predictions.create_index([("group_id", ASCENDING)])
    db["model_info"].replace_one({"_id": "current"},
                                 {"_id": "current", **metrics, "thresholds": thresholds},
                                 upsert=True)
    return predictions


def main():
    while not MODEL_DIR.exists():
        print(f"Waiting for the model at {MODEL_DIR} ...", flush=True)
        time.sleep(5)
    metrics = json.loads((MODEL_ROOT / "metrics.json").read_text())
    thresholds = json.loads((MODEL_ROOT / "thresholds.json").read_text())

    spark = (SparkSession.builder
             .appName("KafkaStreaming - Equipment Failure")
             .config("spark.jars.packages", KAFKA_PACKAGE)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", 4)
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    model = PipelineModel.load(str(MODEL_DIR))
    predictions = setup_mongo(metrics, thresholds)

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("subscribe", KAFKA_TOPIC)
           .option("startingOffsets", STARTING_OFFSETS)
           .option("failOnDataLoss", "false")
           .load())

    query = (score(parse_messages(raw), model).writeStream
             .foreachBatch(make_batch_writer(predictions, thresholds))
             .option("checkpointLocation", CHECKPOINT_DIR)
             .trigger(processingTime=TRIGGER)
             .start())
    print(f"Streaming from Kafka topic '{KAFKA_TOPIC}' to MongoDB '{MONGO_DB}.predictions'",
          flush=True)
    query.awaitTermination()


if __name__ == "__main__":
    main()
