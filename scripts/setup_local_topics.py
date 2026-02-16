#!/usr/bin/env python3
"""
Setup Kafka topics for local development.
"""

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
import sys


TOPICS = [
    "quotes.v1",
    "orders.v1",
    "fills.v1",
    "nbbo.v1",
    "bexec.metrics.v1",
    "bexec.summaries.v1",
    "bexec.alerts.v1",
    "audit.v1"
]


def create_topics(bootstrap_servers="localhost:9092"):
    """Create Kafka topics."""
    print(f"Connecting to Kafka at {bootstrap_servers}...")
    
    admin_client = KafkaAdminClient(
        bootstrap_servers=bootstrap_servers,
        client_id='topic-creator'
    )
    
    topic_list = []
    for topic_name in TOPICS:
        topic_list.append(NewTopic(
            name=topic_name,
            num_partitions=3,
            replication_factor=1,
            topic_configs={
                'retention.ms': '604800000',  # 7 days
                'compression.type': 'snappy'
            }
        ))
    
    try:
        admin_client.create_topics(new_topics=topic_list, validate_only=False)
        print(f"✓ Created {len(TOPICS)} topics:")
        for topic in TOPICS:
            print(f"  - {topic}")
    except TopicAlreadyExistsError:
        print("Topics already exist. Skipping creation.")
    except Exception as e:
        print(f"Error creating topics: {e}")
        sys.exit(1)
    finally:
        admin_client.close()
    
    print("\n✓ Topic setup complete!")


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="Setup Kafka topics")
    parser.add_argument("--bootstrap-servers", default="localhost:9092",
                        help="Kafka bootstrap servers")
    args = parser.parse_args()
    
    create_topics(args.bootstrap_servers)
