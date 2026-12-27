"""Stage 2: the stream processor (the "compute" step).

Reads raw readings, validates them, computes a rolling average per sensor,
flags anomalies, and publishes enriched records to a new topic. Messages that
fail validation go to a dead letter topic (DLQ) instead of crashing the job.
"""

import json
from collections import defaultdict, deque
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, Producer

import config
from kafka_utils import ensure_topics

WINDOW_SIZE = 10            # readings per sensor in the rolling window
MIN_HISTORY = 3             # readings needed before anomaly checks start
ANOMALY_THRESHOLD_C = 1.5   # degrees away from the rolling average


def parse_reading(raw):
    """Return a valid reading dict, or raise ValueError explaining why not."""
    if raw is None or not raw.strip():
        raise ValueError("empty message")
    try:
        reading = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError) as e:
        raise ValueError(f"not valid JSON: {e}") from e
    if not isinstance(reading, dict):
        raise ValueError("JSON is not an object")

    for field in ("sensor_id", "ts", "temp_c"):
        if field not in reading:
            raise ValueError(f"missing field: {field}")
    if not isinstance(reading["sensor_id"], str):
        raise ValueError("sensor_id must be a string")
    temp = reading["temp_c"]
    if isinstance(temp, bool) or not isinstance(temp, (int, float)):
        raise ValueError("temp_c must be a number")
    try:
        datetime.fromisoformat(reading["ts"])
    except (TypeError, ValueError) as e:
        raise ValueError("ts must be an ISO 8601 timestamp") from e
    return reading


class RollingAverager:
    """Keeps the last N values for each sensor."""

    def __init__(self, window_size):
        self.windows = defaultdict(lambda: deque(maxlen=window_size))

    def update(self, sensor_id, value):
        """Add a value. Returns (average before this value, history length before, new average)."""
        window = self.windows[sensor_id]
        history = len(window)
        prev_avg = sum(window) / history if history else None
        window.append(value)
        new_avg = sum(window) / len(window)
        return prev_avg, history, new_avg


def enrich(reading, averager):
    """Turn a raw reading into a processed record."""
    temp = float(reading["temp_c"])
    prev_avg, history, _ = averager.update(reading["sensor_id"], temp)
    is_anomaly = (
        prev_avg is not None
        and history >= MIN_HISTORY
        and abs(temp - prev_avg) > ANOMALY_THRESHOLD_C
    )
    return {
        "sensor_id": reading["sensor_id"],
        "ts": reading["ts"],
        "temp_c": temp,
        # Average of the previous readings: the baseline this reading is judged against.
        "rolling_avg_c": round(prev_avg if prev_avg is not None else temp, 2),
        "window_count": history,
        "is_anomaly": is_anomaly,
        "processed_at": datetime.now(timezone.utc).isoformat(),
    }


def main():
    ensure_topics([config.RAW_TOPIC, config.PROCESSED_TOPIC, config.DLQ_TOPIC])

    consumer = Consumer({
        "bootstrap.servers": config.BOOTSTRAP_SERVERS,
        "group.id": "processor",
        "auto.offset.reset": "earliest",
    })
    producer = Producer({"bootstrap.servers": config.BOOTSTRAP_SERVERS})
    consumer.subscribe([config.RAW_TOPIC])
    averager = RollingAverager(WINDOW_SIZE)
    print(f"Processing {config.RAW_TOPIC} -> {config.PROCESSED_TOPIC} (Ctrl+C to stop)")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"Kafka error: {msg.error()}")
                continue

            try:
                reading = parse_reading(msg.value())
            except ValueError as e:
                producer.produce(
                    config.DLQ_TOPIC,
                    key=msg.key(),
                    value=msg.value() or b"",
                    headers={"error": str(e), "source_offset": str(msg.offset())},
                )
                print(f"DLQ  | partition {msg.partition()} offset {msg.offset()} | {e}")
                continue

            record = enrich(reading, averager)
            producer.produce(
                config.PROCESSED_TOPIC,
                key=record["sensor_id"],
                value=json.dumps(record),
            )
            producer.poll(0)
            flag = "  <-- ANOMALY" if record["is_anomaly"] else ""
            print(
                f"OK   | {record['sensor_id']} {record['temp_c']:6.2f} C "
                f"(avg {record['rolling_avg_c']:6.2f}){flag}"
            )
    except KeyboardInterrupt:
        print("Stopping...")
    finally:
        consumer.close()
        producer.flush()


if __name__ == "__main__":
    main()
