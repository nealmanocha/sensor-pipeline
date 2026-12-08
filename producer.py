import json
import random
import time
from datetime import datetime, timezone

from confluent_kafka import Producer

TOPIC = "sensor-readings"
SENSOR_IDS = ["t-01", "t-02", "t-03"]

producer = Producer({"bootstrap.servers": "localhost:9092"})


def make_reading(sensor_id, last_temp):
    temp = last_temp + random.uniform(-0.3, 0.3)
    return {
        "sensor_id": sensor_id,
        "ts": datetime.now(timezone.utc).isoformat(),
        "temp_c": round(temp, 2),
    }


def on_delivery(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(f"partition {msg.partition()} | offset {msg.offset()} | {msg.value().decode()}")


def main():
    temps = {sid: 21.0 for sid in SENSOR_IDS}
    try:
        while True:
            for sid in SENSOR_IDS:
                reading = make_reading(sid, temps[sid])
                temps[sid] = reading["temp_c"]
                producer.produce(
                    TOPIC,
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