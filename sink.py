"""Stage 3: the S3 sink.

Reads processed records, collects them into batches, and writes each batch to
S3 as a Parquet file in date/hour folders (Hive-style partitioning). Kafka
offsets are committed only after the upload succeeds, so a crash can never
lose data. At worst a batch is written twice (at-least-once delivery).
"""

import io
import json
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, KafkaError

import config
from kafka_utils import ensure_topics

BATCH_SIZE = 100          # flush when this many records are buffered...
FLUSH_INTERVAL_S = 30     # ...or when this many seconds have passed

SCHEMA = pa.schema([
    ("sensor_id", pa.string()),
    ("ts", pa.timestamp("us", tz="UTC")),
    ("temp_c", pa.float64()),
    ("rolling_avg_c", pa.float64()),
    ("window_count", pa.int32()),
    ("is_anomaly", pa.bool_()),
    ("processed_at", pa.timestamp("us", tz="UTC")),
])


def make_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=config.S3_ENDPOINT or None,
        region_name=config.AWS_REGION,
        aws_access_key_id=config.AWS_ACCESS_KEY_ID,
        aws_secret_access_key=config.AWS_SECRET_ACCESS_KEY,
    )


def ensure_bucket(s3):
    try:
        s3.head_bucket(Bucket=config.S3_BUCKET)
    except ClientError:
        s3.create_bucket(Bucket=config.S3_BUCKET)
        print(f"Created bucket s3://{config.S3_BUCKET}")


def to_row(record):
    """Convert a JSON record into a row matching SCHEMA."""
    return {
        "sensor_id": record["sensor_id"],
        "ts": datetime.fromisoformat(record["ts"]),
        "temp_c": float(record["temp_c"]),
        "rolling_avg_c": float(record["rolling_avg_c"]),
        "window_count": int(record["window_count"]),
        "is_anomaly": bool(record["is_anomaly"]),
        "processed_at": datetime.fromisoformat(record["processed_at"]),
    }


def group_by_partition(rows):
    """Split rows into {(date, hour): [rows]} using each reading's own timestamp."""
    groups = defaultdict(list)
    for row in rows:
        ts = row["ts"].astimezone(timezone.utc)
        groups[(ts.strftime("%Y-%m-%d"), ts.strftime("%H"))].append(row)
    return groups


def write_batch(s3, rows):
    """Write rows to S3 as one Parquet file per date/hour folder. Returns [(key, row_count)]."""
    written = []
    for (date, hour), group in group_by_partition(rows).items():
        table = pa.Table.from_pylist(group, schema=SCHEMA)
        buffer = io.BytesIO()
        pq.write_table(table, buffer)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        key = f"{config.S3_PREFIX}/date={date}/hour={hour}/part-{stamp}-{uuid.uuid4().hex[:8]}.parquet"
        s3.put_object(Bucket=config.S3_BUCKET, Key=key, Body=buffer.getvalue())
        written.append((key, len(group)))
    return written


def main():
    ensure_topics([config.PROCESSED_TOPIC])
    s3 = make_s3_client()
    ensure_bucket(s3)

    consumer = Consumer({
        "bootstrap.servers": config.BOOTSTRAP_SERVERS,
        "group.id": "s3-sink",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,   # we commit by hand, after S3 confirms the write
    })
    consumer.subscribe([config.PROCESSED_TOPIC])
    buffer = []
    last_flush = time.monotonic()
    print(f"Sinking {config.PROCESSED_TOPIC} -> s3://{config.S3_BUCKET}/{config.S3_PREFIX}/ "
          f"every {BATCH_SIZE} records or {FLUSH_INTERVAL_S}s (Ctrl+C to stop)")

    def flush():
        nonlocal last_flush
        if buffer:
            written = write_batch(s3, buffer)
            consumer.commit(asynchronous=False)
            for key, count in written:
                print(f"Wrote {count} records -> s3://{config.S3_BUCKET}/{key}")
            buffer.clear()
        last_flush = time.monotonic()

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is not None:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        print(f"Kafka error: {msg.error()}")
                else:
                    try:
                        buffer.append(to_row(json.loads(msg.value())))
                    except (ValueError, KeyError, TypeError) as e:
                        print(f"Skipping bad record at offset {msg.offset()}: {e}")

            if len(buffer) >= BATCH_SIZE or time.monotonic() - last_flush >= FLUSH_INTERVAL_S:
                flush()
    except KeyboardInterrupt:
        print("Stopping, writing final batch...")
        flush()
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
