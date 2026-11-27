"""Part 2, stage 2. Clean every text column and remove duplicate rows."""
import argparse
import re
from pathlib import Path
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from common import TABLES, spark_session


def clean_text(value):
    # Preserve missing values instead of converting them to the literal 'None'.
    return None if value is None else re.sub(r'''[^a-zA-Z0-9,."']''', '', value)


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--data-root', default='data')
    root = Path(p.parse_args().data_root)
    spark = spark_session('bronze_to_silver')
    clean = F.udf(clean_text, StringType())
    try:
        for table in TABLES:
            df = spark.read.parquet(str(root / 'bronze' / table))
            before = df.count()
            # Do not turn an invalid range such as '70-75' into the number 7075.
            if table == 'athlete_bio':
                for name in ('height', 'weight'):
                    number = F.trim(F.col(name)).cast('double')
                    df = df.withColumn(name, F.when(number.isNotNull() & ~F.isnan(number)
                        & (number > 0) & (number < float('inf')), number.cast('string')))
            # Етап 2. UDF для кожної текстової колонки та дедублікація.
            for field in df.schema.fields:
                if isinstance(field.dataType, StringType):
                    df = df.withColumn(field.name, clean(F.col(field.name)))
            df = df.dropDuplicates().cache()
            df.write.mode('overwrite').parquet(str(root / 'silver' / table))
            print(f'SILVER {table} before={before} after={df.count()}', flush=True)
            df.show(5, truncate=18)
            df.unpersist()
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
