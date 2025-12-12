"""Script to create Kafka topics."""

import argparse
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError


def create_topic(bootstrap_servers: str, topic_name: str, partitions: int = 1, replication_factor: int = 1):
    """Create a Kafka topic."""
    admin_client = KafkaAdminClient(
        bootstrap_servers=bootstrap_servers,
        client_id='topic-creator'
    )
    
    topic = NewTopic(
        name=topic_name,
        num_partitions=partitions,
        replication_factor=replication_factor
    )
    
    try:
        admin_client.create_topics(new_topics=[topic], validate_only=False)
        print(f"Topic '{topic_name}' created successfully")
    except TopicAlreadyExistsError:
        print(f"Topic '{topic_name}' already exists")
    except Exception as e:
        print(f"Error creating topic: {e}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description='Create Kafka topics')
    parser.add_argument('--bootstrap-servers', default='localhost:9092',
                       help='Kafka bootstrap servers')
    parser.add_argument('--topic', required=True,
                       help='Topic name')
    parser.add_argument('--partitions', type=int, default=1,
                       help='Number of partitions')
    parser.add_argument('--replication-factor', type=int, default=1,
                       help='Replication factor')
    
    args = parser.parse_args()
    
    create_topic(
        args.bootstrap_servers,
        args.topic,
        args.partitions,
        args.replication_factor
    )

