"""Create the two dedicated local Kafka topics if they do not exist."""
import os
from kafka.admin import KafkaAdminClient, NewTopic

if __name__ == '__main__':
    admin = KafkaAdminClient(bootstrap_servers=os.environ['KAFKA_BOOTSTRAP_SERVERS'])
    try:
        topics = [os.environ.get('KAFKA_INPUT_TOPIC', 'athlete_event_results'),
                  os.environ.get('KAFKA_OUTPUT_TOPIC', 'athlete_avg_stats')]
        existing = set(admin.list_topics())
        missing = [NewTopic(name, num_partitions=1, replication_factor=1)
                   for name in topics if name not in existing]
        if missing:
            admin.create_topics(missing)
        print('Topics ready:', ', '.join(topics))
    finally:
        admin.close()
