"""Small Kafka helpers shared by the producer, consumer, and sink."""

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

import config


def ensure_topics(topic_names, partitions=config.TOPIC_PARTITIONS):
    """Create any of the given topics that don't exist yet."""
    admin = AdminClient({"bootstrap.servers": config.BOOTSTRAP_SERVERS})
    existing = set(admin.list_topics(timeout=10).topics)
    missing = [
        NewTopic(name, num_partitions=partitions, replication_factor=1)
        for name in topic_names
        if name not in existing
    ]
    if not missing:
        return

    for name, future in admin.create_topics(missing).items():
        try:
            future.result()
            print(f"Created topic {name}")
        except KafkaException as e:
            if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
