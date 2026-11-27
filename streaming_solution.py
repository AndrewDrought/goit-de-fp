"""Part 1. Kafka + static JDBC enrichment, cumulative averages, dual sink."""
import argparse
import os
from pyspark.sql import functions as F, types as T
from common import spark_session, read_mysql, valid_bio, enrich, averages, jdbc_options, GROUP_KEYS

from mysql_sink import ensure_output_table

EVENT_SCHEMA = T.StructType([T.StructField(name, T.StringType(), True) for name in (
    'edition', 'edition_id', 'country_noc', 'sport', 'event', 'result_id',
    'athlete', 'athlete_id', 'pos', 'medal', 'isTeamSport')])


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--available-now', action='store_true')
    p.add_argument('--checkpoint', default='checkpoints/athlete_stats')
    args = p.parse_args()
    ensure_output_table()
    spark = spark_session('olympic_streaming_features')
    kafka = os.environ['KAFKA_BOOTSTRAP_SERVERS']
    # Етап 1. Читання біологічних показників через JDBC.
    bio = read_mysql(spark, 'olympic_dataset.athlete_bio')
    # Етап 2. Видалення порожніх та нечислових зросту і ваги.
    bio = valid_bio(bio).select('athlete_id', 'sex', 'height', 'weight').cache()
    print(f'Valid athletes={bio.count()}', flush=True)
    # Етап 3.б. Kafka JSON -> окремі колонки DataFrame.
    raw = (spark.readStream.format('kafka').option('kafka.bootstrap.servers', kafka)
           .option('subscribe', os.environ.get('KAFKA_INPUT_TOPIC', 'athlete_event_results'))
           .option('startingOffsets', 'earliest').option('maxOffsetsPerTrigger', 100000).load())
    events = raw.select(F.from_json(F.col('value').cast('string'), EVENT_SCHEMA).alias('event')).select('event.*')
    # Етап 4. Stream-static join за athlete_id, країна з результату виступу.
    joined = enrich(events, bio)
    # Етап 5. Накопичувальні середні за sport, medal, sex, country_noc.
    stats = averages(joined)

    def write_batch(batch_df, batch_id):
        # One cached materialization gives both sinks identical values and UTC time.
        result = (batch_df.withColumn('timestamp', F.current_timestamp())
                  .withColumn('batch_id', F.lit(batch_id)).persist())
        try:
            rows = result.count()
            if not rows:
                return
            # Етап 6.а. Запис JSON у вихідний Kafka-топік.
            payload = result.select(
                F.to_json(F.struct(*GROUP_KEYS, 'batch_id')).alias('key'),
                F.to_json(F.struct(*result.columns)).alias('value'))
            (payload.write.format('kafka').option('kafka.bootstrap.servers', kafka)
             .option('topic', os.environ.get('KAFKA_OUTPUT_TOPIC', 'athlete_avg_stats')).save())
            # Етап 6.б. Запис тих самих оновлень у MySQL через JDBC.
            (result.write.format('jdbc').options(**jdbc_options())
             .option('dbtable', os.environ.get('MYSQL_OUTPUT_TABLE', 'athlete_avg_stats'))
             .mode('append').save())
            print(f'BATCH {batch_id}: {rows} aggregate updates written to Kafka and MySQL', flush=True)
            result.orderBy(*GROUP_KEYS).show(5, truncate=18)
        finally:
            result.unpersist()

    try:
        writer = (stats.writeStream.outputMode('update').foreachBatch(write_batch)
                  .option('checkpointLocation', args.checkpoint))
        writer = writer.trigger(availableNow=True) if args.available_now else writer.trigger(processingTime='10 seconds')
        writer.start().awaitTermination()
    finally:
        bio.unpersist()
        spark.stop()


if __name__ == '__main__':
    main()
