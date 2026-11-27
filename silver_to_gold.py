"""Part 2, stage 3. Join silver tables and calculate grouped averages."""
import argparse
from pathlib import Path
from pyspark.sql import functions as F
from common import spark_session, valid_bio, enrich, averages, GROUP_KEYS


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--data-root', default='data')
    root = Path(p.parse_args().data_root)
    spark = spark_session('silver_to_gold')
    try:
        bio = valid_bio(spark.read.parquet(str(root / 'silver' / 'athlete_bio')))
        events = spark.read.parquet(str(root / 'silver' / 'athlete_event_results'))
        # Етап 3. Join за athlete_id та агрегація за чотирма вимірами.
        gold = averages(enrich(events, bio)).withColumn('timestamp', F.current_timestamp())
        gold.write.mode('overwrite').parquet(str(root / 'gold' / 'avg_stats'))
        result = spark.read.parquet(str(root / 'gold' / 'avg_stats'))
        print(f'GOLD avg_stats groups={result.count()}', flush=True)
        result.orderBy(*GROUP_KEYS).show(10, truncate=18)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
