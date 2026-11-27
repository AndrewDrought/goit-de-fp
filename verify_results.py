"""Read both sinks back and compare each emitted aggregate update."""
import json
import os
import time
from datetime import datetime, timezone
from urllib.parse import urlsplit, unquote
from kafka import KafkaConsumer, TopicPartition
import pymysql


def main():
    url = urlsplit(os.environ['MYSQL_JDBC_URL'].removeprefix('jdbc:'))
    conn = pymysql.connect(host=url.hostname, port=url.port or 3306,
        user=os.environ['MYSQL_USER'], password=os.environ['MYSQL_PASSWORD'],
        database=unquote(url.path.lstrip('/')), cursorclass=pymysql.cursors.DictCursor,
        init_command="SET time_zone='+00:00'")
    try:
        with conn.cursor() as cur:
            # The compose project fixes the local output table name.
            cur.execute('SELECT * FROM athlete_avg_stats')
            rows = cur.fetchall()
    finally:
        conn.close()
    topic = os.environ.get('KAFKA_OUTPUT_TOPIC', 'athlete_avg_stats')
    consumer = KafkaConsumer(bootstrap_servers=os.environ['KAFKA_BOOTSTRAP_SERVERS'],
        enable_auto_commit=False, group_id=None)
    try:
        partitions = consumer.partitions_for_topic(topic)
        if not partitions:
            raise RuntimeError('Output topic does not exist')
        tps = [TopicPartition(topic, p) for p in sorted(partitions)]
        consumer.assign(tps)
        beginnings = consumer.beginning_offsets(tps)
        ends = consumer.end_offsets(tps)
        for tp in tps:
            consumer.seek(tp, beginnings[tp])
        messages = []
        deadline = time.monotonic() + 120
        while any(consumer.position(tp) < ends[tp] for tp in tps):
            if time.monotonic() > deadline:
                raise TimeoutError('Could not read all Kafka output records')
            for tp, records in consumer.poll(timeout_ms=1000).items():
                messages.extend(json.loads(r.value) for r in records if r.offset < ends[tp])
    finally:
        consumer.close()
    keys = ('sport', 'medal', 'sex', 'country_noc', 'batch_id')
    index = {tuple(r[k] for k in keys): r for r in rows}
    assert rows, 'No aggregate results'
    assert len(index) == len(rows), 'Duplicate batch/group versions in MySQL'
    assert len(messages) == len(rows), 'Kafka/MySQL row counts differ'
    seen = set()
    for msg in messages:
        key = tuple(msg[k] for k in keys)
        assert key not in seen, 'Duplicate Kafka batch/group version'
        seen.add(key)
        row = index[key]
        for field in ('avg_height', 'avg_weight', 'event_count'):
            assert row[field] == msg[field], (key, field)
        sql_time = row['timestamp'].replace(tzinfo=timezone.utc)
        kafka_time = datetime.fromisoformat(msg['timestamp'].replace('Z', '+00:00'))
        assert abs((sql_time - kafka_time).total_seconds()) < .001, key
    print(f'PASS: {len(rows)} identical updates in Kafka and MySQL')
    print('Batches:', sorted({r['batch_id'] for r in rows}))
    print('Latest keys:', len({tuple(r[k] for k in keys[:-1]) for r in rows}))


if __name__ == '__main__':
    main()
