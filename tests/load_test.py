"""Load testing script for the streaming platform."""

import json
import time
import argparse
from kafka import KafkaProducer
from datetime import datetime, timedelta
import random
import string


def generate_event(event_id: int, user_id: str = None) -> dict:
    """Generate a random test event."""
    if user_id is None:
        user_id = f"user_{random.randint(1, 1000)}"
    
    event_types = ["page_view", "click", "purchase", "signup", "logout"]
    event_type = random.choice(event_types)
    
    event_ts = datetime.now() - timedelta(seconds=random.randint(0, 3600))
    
    return {
        "event_id": f"evt_{event_id:08d}",
        "user_id": user_id,
        "session_id": f"sess_{random.randint(1, 100)}",
        "event_type": event_type,
        "event_ts": event_ts.isoformat() + "Z",
        "metadata": {
            "page": f"/page_{random.randint(1, 10)}",
            "referrer": f"https://example.com/{random.choice(['home', 'about', 'contact'])}"
        },
        "properties": {
            "duration": str(random.randint(1, 300)),
            "value": str(random.uniform(0, 1000))
        }
    }


def load_test(
    bootstrap_servers: str,
    topic: str,
    num_events: int,
    events_per_second: int,
    batch_size: int = 100
):
    """Run load test by sending events to Kafka."""
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        batch_size=batch_size,
        linger_ms=10
    )
    
    print(f"Starting load test:")
    print(f"  Topic: {topic}")
    print(f"  Total events: {num_events}")
    print(f"  Target rate: {events_per_second} events/sec")
    print(f"  Batch size: {batch_size}")
    
    start_time = time.time()
    sent_count = 0
    
    try:
        for i in range(num_events):
            event = generate_event(i)
            producer.send(topic, event)
            sent_count += 1
            
            # Rate limiting
            if sent_count % events_per_second == 0:
                elapsed = time.time() - start_time
                expected_time = sent_count / events_per_second
                if elapsed < expected_time:
                    time.sleep(expected_time - elapsed)
            
            # Progress update
            if sent_count % 1000 == 0:
                elapsed = time.time() - start_time
                rate = sent_count / elapsed
                print(f"Sent {sent_count}/{num_events} events ({rate:.0f} events/sec)")
        
        producer.flush()
        total_time = time.time() - start_time
        actual_rate = sent_count / total_time
        
        print(f"\nLoad test completed:")
        print(f"  Total events sent: {sent_count}")
        print(f"  Total time: {total_time:.2f} seconds")
        print(f"  Actual rate: {actual_rate:.0f} events/sec")
        
    except KeyboardInterrupt:
        print("\nLoad test interrupted")
        producer.flush()
    except Exception as e:
        print(f"Error during load test: {e}")
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description='Load test for event streaming platform')
    parser.add_argument('--bootstrap-servers', default='localhost:9092',
                       help='Kafka bootstrap servers')
    parser.add_argument('--topic', default='user-events',
                       help='Kafka topic name')
    parser.add_argument('--num-events', type=int, default=10000,
                       help='Total number of events to send')
    parser.add_argument('--events-per-second', type=int, default=1000,
                       help='Target events per second')
    parser.add_argument('--batch-size', type=int, default=100,
                       help='Kafka producer batch size')
    
    args = parser.parse_args()
    
    load_test(
        args.bootstrap_servers,
        args.topic,
        args.num_events,
        args.events_per_second,
        args.batch_size
    )

