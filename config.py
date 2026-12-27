"""Shared settings for every stage of the pipeline.

Each value can be overridden with an environment variable, so the same code
can point at real AWS later by changing settings instead of code.
"""

import os

# Kafka
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
RAW_TOPIC = "sensor-readings"          # producer.py writes here
PROCESSED_TOPIC = "sensor-processed"   # consumer.py writes enriched readings here
DLQ_TOPIC = "sensor-readings-dlq"      # consumer.py sends bad messages here
TOPIC_PARTITIONS = 3

# S3 (LocalStack by default; set S3_ENDPOINT="" to use real AWS)
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:4566")
S3_BUCKET = os.getenv("S3_BUCKET", "sensor-lake")
S3_PREFIX = "processed"
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID", "test")          # LocalStack accepts any value
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "test")
