"""Pipeline tests that run without Kafka or MongoDB servers.

- The producer's messages are checked for valid JSON.
- The Spark streaming logic (parse JSON -> Phase 1 features -> model ->
  insights -> MongoDB documents) runs as a real Structured Streaming query.
  A folder of JSON lines replaces Kafka (both give Spark a text `value`
  column) and mongomock replaces MongoDB.

Run inside the Spark container (after the model has been trained):
    docker compose run --rm spark-consumer python -m pytest -q tests
"""
import json
import os
import sys
import time
from pathlib import Path
from uuid import uuid4

import mongomock
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "spark")]

from common.insights import corrective_action, find_alerts, risk_level  # noqa: E402
from common.simulator import row_to_message, simulate_batch  # noqa: E402

MODEL_ROOT = Path(os.getenv("MODEL_ROOT", ROOT / "models"))


def make_messages(n=60, batch=1000):
    rows = simulate_batch(batch, 1000).head(n)
    return [row_to_message(row, str(uuid4())) for _, row in rows.iterrows()]


def test_messages_are_valid_json():
    messages = make_messages(400)
    for message in messages:
        text = json.dumps(message, allow_nan=False)      # fails on NaN
        assert json.loads(text)["message_id"] == message["message_id"]
    assert any(m["temperature_c"] is None for m in messages), "missing temps are sent as null"


def test_insight_rules():
    assert risk_level(0.7) == "HIGH" and risk_level(0.3) == "MEDIUM" and risk_level(0.1) == "LOW"
    reading = {"vibration_mm_s": 9.0, "temperature_c": 70.0, "pressure_bar": 5.0,
               "load_pct": 90.0, "hours_since_service": 100.0,
               "temperature_above_reference_c": 1.0}
    alerts = find_alerts(reading)
    assert alerts[:3] == ["high_vibration", "low_pressure", "overload"]
    assert corrective_action("HIGH", alerts).startswith("Inspect within 24 h. Inspect bearings")
    assert find_alerts({"temperature_c": None, "vibration_mm_s": None}) == ["sensor_fault"]
    assert corrective_action("LOW", []) == "No action needed. Continue monitoring."


@pytest.mark.skipif(not (MODEL_ROOT / "equipment_failure_gbt").exists(),
                    reason="Train the model first (docker compose run --rm trainer)")
def test_streaming_job_end_to_end(tmp_path):
    from pyspark.ml import PipelineModel
    from pyspark.sql import SparkSession, functions as F
    from stream_processor import make_batch_writer, parse_messages, score

    spark = (SparkSession.builder.master("local[2]").appName("pipeline-test")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    model = PipelineModel.load(str(MODEL_ROOT / "equipment_failure_gbt"))
    thresholds = json.loads((MODEL_ROOT / "thresholds.json").read_text())
    collection = mongomock.MongoClient()["equipment_monitoring"]["predictions"]

    inbox = tmp_path / "inbox"
    inbox.mkdir()
    messages = make_messages(60)
    # Two files = two micro-batches; one bad line is ignored.
    (inbox / "part1.json").write_text("\n".join(json.dumps(m) for m in messages[:30]) + "\nnot json\n")

    raw = (spark.readStream.format("text").load(str(inbox))
           .withColumn("timestamp", F.current_timestamp()))
    query = (score(parse_messages(raw), model).writeStream
             .foreachBatch(make_batch_writer(collection, thresholds))
             .option("checkpointLocation", str(tmp_path / "checkpoint"))
             .trigger(processingTime="1 second").start())
    try:
        deadline = time.time() + 120
        while collection.count_documents({}) < 30 and time.time() < deadline:
            time.sleep(1)
        (inbox / "part2.json").write_text("\n".join(json.dumps(m) for m in messages[30:]) + "\n")
        while collection.count_documents({}) < 60 and time.time() < deadline:
            time.sleep(1)
    finally:
        query.stop()

    docs = list(collection.find())
    assert len(docs) == 60
    assert {d["_id"] for d in docs} == {m["message_id"] for m in messages}
    for doc in docs:
        assert 0.0 <= doc["failure_probability"] <= 1.0
        assert doc["risk_level"] in {"LOW", "MEDIUM", "HIGH"}
        assert doc["corrective_action"]
        assert doc["event_time"] is not None and doc["processed_at"] is not None
    # Invalid vibration (-1) must have become null and raised a sensor fault.
    for message in messages:
        if message["vibration_mm_s"] is not None and message["vibration_mm_s"] < 0:
            doc = collection.find_one({"_id": message["message_id"]})
            assert doc["vibration_mm_s"] is None and "sensor_fault" in doc["alerts"]
