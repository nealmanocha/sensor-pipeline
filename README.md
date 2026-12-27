# Sensor Data Pipeline

A small, end-to-end streaming data pipeline that runs entirely on a laptop for free. Fake temperature sensors publish readings to Kafka, a stream processor validates and enriches them, a sink batches them into Parquet files in an S3 data lake, and DuckDB queries the lake with SQL.

It uses the same building blocks as production pipelines at companies like Netflix and Uber, with local stand-ins for the AWS pieces, so the code can point at real AWS by changing settings.

## Architecture

```mermaid
flowchart LR
    P["producer.py<br/>fake sensors"] -->|sensor-readings| K[("Kafka")]
    K --> C["consumer.py<br/>validate + rolling avg + anomalies"]
    C -->|sensor-processed| K
    C -->|sensor-readings-dlq| K
    K --> S["sink.py<br/>batch to Parquet"]
    S --> L[("S3 data lake<br/>LocalStack")]
    L --> Q["query.py<br/>DuckDB SQL"]
```

| Stage | File | What it does | AWS equivalent |
|---|---|---|---|
| Source | `producer.py` | Three fake sensors send a JSON reading every second, keyed by `sensor_id`. About 2% of readings are spikes. | IoT Core or an app using the AWS SDK |
| Buffer | Kafka (Docker) | Stores messages durably in 3 partitions so producers and consumers never depend on each other. | Kinesis Data Streams or Amazon MSK |
| Compute | `consumer.py` | Validates each message, keeps a rolling average per sensor, flags anomalies, and routes bad messages to a dead letter topic. | Lambda or Managed Service for Apache Flink |
| Sink | `sink.py` | Buffers records and writes Parquet files to S3, partitioned by date and hour. | Kinesis Data Firehose or Kafka Connect |
| Storage | LocalStack S3 (Docker) | The data lake. | Amazon S3 |
| Query | `query.py` | Runs SQL directly over the Parquet files. | Amazon Athena |

## Quick start

**Requirements:** Docker Desktop and Python 3.10+.

```bash
# 1. Start Kafka and LocalStack
docker compose up -d

# 2. Set up Python
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Run each stage in its own terminal (activate `.venv` in each):

```bash
python producer.py   # terminal 1: start the sensors
python consumer.py   # terminal 2: process the stream
python sink.py       # terminal 3: write batches to S3
```

The sink writes a file every 100 records or 30 seconds. After a minute or two, query the lake:

```bash
python query.py                                              # built-in report
python query.py "SELECT * FROM readings WHERE is_anomaly"    # your own SQL
```

Useful checks:

```bash
# List files in the data lake
docker exec localstack awslocal s3 ls s3://sensor-lake --recursive

# See messages that failed validation
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --topic sensor-readings-dlq --from-beginning --bootstrap-server localhost:9092 \
  --property print.headers=true
```

Stop everything with `docker compose stop` (keeps data) or `docker compose down` (deletes the containers and their data).

## Design decisions

- **Kafka in the middle (decoupling).** Each stage only knows a topic name. Any stage can crash, restart, or be replaced without touching the others, and a backlog simply waits in Kafka.
- **Keyed messages.** Readings are keyed by `sensor_id`, so each sensor always lands on the same partition and its readings stay in order. Kafka guarantees order within a partition, not across a topic.
- **Dead letter queue.** Invalid messages (empty, not JSON, missing fields) go to `sensor-readings-dlq` with the error in a header, instead of crashing the processor or silently disappearing.
- **Commit after write (at-least-once).** The sink turns off auto-commit and commits Kafka offsets only after S3 confirms the upload. A crash can cause a batch to be written twice, but never lost.
- **Batching before S3.** S3 objects can't be appended to, and millions of tiny files are slow and expensive to query. Batching trades a little latency for far fewer, larger files.
- **Parquet + Hive-style partitions.** Columnar Parquet files compress well and let queries read only the columns they need. Paths like `date=2026-12-27/hour=21/` let query engines skip folders a query doesn't touch.
- **Config through environment variables.** `config.py` reads endpoints and credentials from the environment, so pointing at real AWS means setting `S3_ENDPOINT=""` and real credentials, not rewriting code.

## Project structure

```
.
├── docker-compose.yml   # Kafka + LocalStack (infrastructure as code)
├── config.py            # shared settings
├── kafka_utils.py       # topic creation helper
├── producer.py          # stage 1: fake sensors
├── consumer.py          # stage 2: validation, rolling average, anomalies
├── sink.py              # stage 3: batch to Parquet in S3
├── query.py             # stage 4: SQL over the lake
└── requirements.txt
```

## Limitations and next steps

- LocalStack's free Community image doesn't persist data, so the S3 bucket is empty after LocalStack restarts. Kafka's data survives `docker compose stop` but not `down`.
- The processor keeps rolling windows in memory, so they reset when it restarts. A production system would use a stateful engine like Flink.
- Ideas: a live dashboard as a second consumer group, running the Python stages as containers in `docker-compose.yml`, or swapping the Python processor for Flink.
