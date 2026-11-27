"""Part 1, stage 3a. Publish the MySQL event table as Kafka JSON records."""
import os
from pyspark.sql import functions as F
from common import spark_session, read_mysql


def main():
    spark = spark_session('mysql_events_to_kafka')
    try:
        # Етап 3.а. Читання athlete_event_results з MySQL і запис у Kafka.
        df = read_mysql(spark, 'olympic_dataset.athlete_event_results')
        payload = df.select(F.col('athlete_id').cast('string').alias('key'),
                            F.to_json(F.struct(*df.columns),
                                      options={'ignoreNullFields': 'false'}).alias('value'))
        payload.write.format('kafka').option('kafka.bootstrap.servers',
            os.environ['KAFKA_BOOTSTRAP_SERVERS']).option('topic',
            os.environ.get('KAFKA_INPUT_TOPIC', 'athlete_event_results')).save()
        print(f'Published {df.count()} event records', flush=True)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
