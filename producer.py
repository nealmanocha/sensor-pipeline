"""Stage 1: a fake temperature sensor that publishes readings to Kafka.

Each sensor drifts slowly, and roughly 2% of readings are spikes so the
consumer's anomaly detection has something to catch.
"""

import json
import random
import time
from datetime import datetime, timezone

from confluent_kafka import Producer

import config
from kafka_utils import ensure_topics

SENSOR_IDS = ["t-01", "t-02", "t-03"]
SPIKE_CHANCE = 0.02

producer = Producer({"bootstrap.servers": config.BOOTSTRAP_SERVERS})


def next_temp(last_temp):
    """Drift the sensor's true temperature by a small random amount."""
    return last_temp + random.uniform(-0.3, 0.3)


def make_reading(sensor_id, true_temp):
    """Build a reading. Occasionally report a spike instead of the true value."""
    reported = true_temp
    if random.random() < SPIKE_CHANCE:
        reported += random.choice([-1, 1]) * random.uniform(3, 6)
    return {
        "sensor_id": sensor_id,
        "ts": datetime.now(timezone.utc).isoformat(),
        "temp_c": round(reported, 2),
    }


def on_delivery(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(f"partition {msg.partition()} | offset {msg.offset()} | {msg.value().decode()}")


def main():
    ensure_topics([config.RAW_TOPIC])
    temps = {sid: 21.0 for sid in SENSOR_IDS}
    try:
        while True:
            for sid in SENSOR_IDS:
                temps[sid] = next_temp(temps[sid])
                reading = make_reading(sid, temps[sid])
                producer.produce(
                    config.RAW_TOPIC,
                    key=sid,
                    value=json.dumps(reading),
                    on_delivery=on_delivery,
                )
            producer.poll(0)
            time.sleep(1)
    except KeyboardInterrupt:
        print("Stopping...")
    finally:
        producer.flush()


if __name__ == "__main__":
    main()
