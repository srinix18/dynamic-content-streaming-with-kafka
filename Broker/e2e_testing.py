"""
Simple end-to-end check: produce a test message and consume it to validate routing/reliability.

Usage:
  python broker/e2e_check.py --topic <topic_name> [--timeout 10]

This script will:
  - Load config.json (project root)
  - Create a temporary consumer (unique group)
  - Produce a single test message to the topic
  - Wait for the consumer to receive the message (within timeout)

Exit codes:
  0 - success (message produced and consumed)
  1 - failure
"""

import os
import sys
import json
import time
import uuid
import argparse

from kafka import KafkaProducer, KafkaConsumer


def load_config(path=None):
    if path is None:
        path = os.path.join(os.path.dirname(os.path.dirname(__file__)), 'config.json')
    with open(path, 'r') as f:
        return json.load(f)


def main():
    parser = argparse.ArgumentParser(description='End-to-end produce->consume check')
    parser.add_argument('--topic', type=str, required=True, help='Topic to test')
    parser.add_argument('--timeout', type=int, default=10, help='Seconds to wait for consumer')
    args = parser.parse_args()

    config = None
    try:
        config = load_config()
    except Exception as e:
        print(f"\u2717 Could not load config.json: {e}")
        return 1

    bs = config.get('bootstrap_servers')
    if not bs:
        print("\u2717 bootstrap_servers not configured in config.json")
        return 1

    test_id = str(uuid.uuid4())
    payload = {'e2e_test_id': test_id, 'ts': time.time()}

    # Create consumer first so it can be ready to receive
    group_id = f'e2e-check-{test_id}'
    try:
        consumer = KafkaConsumer(
            args.topic,
            bootstrap_servers=bs,
            group_id=group_id,
            auto_offset_reset='latest',
            consumer_timeout_ms=1000
        )
    except Exception as e:
        print(f"\u2717 Failed to create consumer: {e}")
        return 1

    try:
        producer = KafkaProducer(
            bootstrap_servers=bs,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all',
            retries=5
        )
    except Exception as e:
        print(f"\u2717 Failed to create producer: {e}")
        consumer.close()
        return 1

    print(f"\U0001f50d E2E: Producing test message to topic '{args.topic}' (id={test_id})")
    try:
        fut = producer.send(args.topic, value=payload)
        fut.get(timeout=20)
        producer.flush()
    except Exception as e:
        print(f"\u2717 Failed to produce test message: {e}")
        producer.close()
        consumer.close()
        return 1

    print("\u2713 E2E: Message produced, waiting for consumer...")

    start = time.time()
    received = False
    try:
        while time.time() - start < args.timeout:
            for msg in consumer:
                try:
                    data = json.loads(msg.value.decode('utf-8'))
                except Exception:
                    continue
                if data.get('e2e_test_id') == test_id:
                    print(f"\u2713 E2E: Consumer received message (partition={msg.partition} offset={msg.offset})")
                    received = True
                    break
            if received:
                break
            time.sleep(0.5)
    except Exception as e:
        print(f"\u2717 Error while consuming: {e}")

    producer.close()
    consumer.close()

    if received:
        print("\U0001f389 E2E check succeeded")
        return 0
    else:
        print("\u2717 E2E check FAILED: message not consumed within timeout")
        return 1


if __name__ == '__main__':
    sys.exit(main())