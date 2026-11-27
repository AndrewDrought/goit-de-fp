"""Print actual JSON messages from the output topic."""
import argparse
import json
import os
from kafka import KafkaConsumer


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--limit', type=int, default=5)
    args = p.parse_args()
    topic = os.environ.get('KAFKA_OUTPUT_TOPIC', 'athlete_avg_stats')
    consumer = KafkaConsumer(topic, bootstrap_servers=os.environ['KAFKA_BOOTSTRAP_SERVERS'],
        auto_offset_reset='earliest', enable_auto_commit=False, group_id=None,
        consumer_timeout_ms=15000, value_deserializer=lambda b: json.loads(b.decode()))
    try:
        for i, message in enumerate(consumer):
            print(f'{message.topic}[{message.partition}] offset={message.offset}')
            print(json.dumps(message.value, indent=2, ensure_ascii=False), flush=True)
            if i + 1 >= args.limit:
                break
    finally:
        consumer.close()


if __name__ == '__main__':
    main()
