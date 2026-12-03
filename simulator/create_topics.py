"""Pre-create the Kafka topics on Aiven (free tier: 5 topics, 2 partitions each).

Usage:  python simulator/create_topics.py
"""
import sys

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

import config


def main():
    admin = AdminClient(config.kafka_config())
    existing = set(admin.list_topics(timeout=30).topics)
    print(f"Existing topics: {sorted(t for t in existing if not t.startswith('__consumer'))}")

    wanted = [t for t in config.ALL_TOPICS if t not in existing]
    if not wanted:
        print("All topics already exist.")
        return 0

    new_topics = [
        NewTopic(t, num_partitions=config.TOPIC_PARTITIONS, replication_factor=config.TOPIC_REPLICATION_FACTOR)
        for t in wanted
    ]
    failed = False
    for topic, future in admin.create_topics(new_topics, request_timeout=30).items():
        try:
            future.result()
            print(f"Created {topic} ({config.TOPIC_PARTITIONS} partitions)")
        except KafkaException as exc:
            failed = True
            print(f"FAILED  {topic}: {exc}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
