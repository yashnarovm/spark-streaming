"""Script to generate test events and send to Kafka."""

import json
import time
import argparse
from kafka import KafkaProducer
from datetime import datetime, timedelta
import random


def generate_event(event_id: int, user_id: str = None) -> dict:
    """Generate a test event."""
    if user_id is None:
        user_id = f"user_{random.randint(1, 100)}"
    
    event_types = ["page_view", "click", "purchase", "signup", "logout"]
    event_type = random.choice(event_types)
    
    # Random timestamp within last hour
    event_ts = datetime.now() - timedelta(seconds=random.randint(0, 3600))
    
    return {
        "event_id": f"evt_{event_id:08d}",
        "user_id": user_id,
        "session_id": f"sess_{random.randint(1, 50)}",
        "event_type": event_type,
        "event_ts": event_ts.isoformat() + "Z",
        "metadata": {
            "page": f"/page_{random.randint(1, 10)}",
            "referrer": "https://example.com"
        },
        "properties": {
            "duration": str(random.randint(1, 300)),
            "value": str(random.uniform(0, 1000))
        }
    }


def main():
    parser = argparse.ArgumentParser(description='Generate test events')
    parser.add_argument('--bootstrap-servers', default='localhost:9092',
                       help='Kafka bootstrap servers')
    parser.add_argument('--topic', default='user-events',
                       help='Kafka topic')
    parser.add_argument('--num-events', type=int, default=100,
                       help='Number of events to generate')
    parser.add_argument('--rate', type=int, default=10,
                       help='Events per second')
    
    args = parser.parse_args()
    
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    print(f"Generating {args.num_events} events to topic '{args.topic}'...")
    
    for i in range(args.num_events):
        event = generate_event(i)
        producer.send(args.topic, event)
        
        if (i + 1) % args.rate == 0:
            time.sleep(1)
            print(f"Sent {i + 1}/{args.num_events} events")
    
    producer.flush()
    print("Done!")


if __name__ == "__main__":
    main()

