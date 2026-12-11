"""Kafka producer (the "Data Sources" box).

Follows the producer notebook from the Week 12 video: build a message for
each row, json.dumps it, producer.produce(topic, value), producer.poll(0),
sleep, and producer.flush() at the end.

Instead of the fake-news dataset, each row comes from the Phase 1 equipment
simulator, so the stream looks like live sensor readings from 100
production lines.
"""
import json
import os
import signal
import time
from uuid import uuid4

from confluent_kafka import Producer

from common.simulator import row_to_message, simulate_batch

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
TOPIC = os.getenv("KAFKA_TOPIC", "equipment-readings")
MESSAGES_PER_SECOND = float(os.getenv("MESSAGES_PER_SECOND", "5"))
MAX_MESSAGES = int(os.getenv("MAX_MESSAGES", "0"))      # 0 = run forever
FIRST_BATCH = 1000            # batches the model never saw during training
ROWS_PER_BATCH = 1000

running = True


def stop(*_):
    global running
    running = False


def delivery_report(error, message):
    if error is not None:
        print(f"Delivery failed: {error}", flush=True)


def main():
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "client.id": "equipment-producer"})
    delay = 1 / MESSAGES_PER_SECOND if MESSAGES_PER_SECOND > 0 else 0
    sent, batch = 0, FIRST_BATCH
    print(f"Sending readings to '{TOPIC}' on {BOOTSTRAP} "
          f"at {MESSAGES_PER_SECOND} messages/second", flush=True)

    while running:
        for _, row in simulate_batch(batch, ROWS_PER_BATCH).iterrows():
            if not running or (MAX_MESSAGES and sent >= MAX_MESSAGES):
                break
            message = row_to_message(row, message_id=str(uuid4()))
            producer.produce(topic=TOPIC, key=str(message["group_id"]),
                             value=json.dumps(message).encode("utf-8"),
                             callback=delivery_report)
            producer.poll(0)
            sent += 1
            if sent % 50 == 0:
                print(f"Sent {sent} messages. Last: line {message['group_id']}, "
                      f"temp {message['temperature_c']}, vibration {message['vibration_mm_s']}",
                      flush=True)
            time.sleep(delay)
        if MAX_MESSAGES and sent >= MAX_MESSAGES:
            break
        batch += 1

    producer.flush()
    print(f"Done. Sent {sent} messages.", flush=True)


if __name__ == "__main__":
    main()
