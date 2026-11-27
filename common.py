"""Shared validation and Spark/JDBC configuration."""
import os
from pyspark.sql import SparkSession, functions as F

TABLES = ('athlete_bio', 'athlete_event_results')
GROUP_KEYS = ['sport', 'medal', 'sex', 'country_noc']


def spark_session(name):
    builder = (SparkSession.builder.appName(name)
               .config('spark.sql.session.timeZone', 'UTC')
               .config('spark.sql.shuffle.partitions', '2')
               .config('spark.sql.ansi.enabled', 'false'))
    return builder.getOrCreate()


def jdbc_options():
    url = os.environ['MYSQL_JDBC_URL']
    url += ('&' if '?' in url else '?') + 'connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true'
    return dict(url=url,
                user=os.environ['MYSQL_USER'],
                password=os.environ['MYSQL_PASSWORD'],
                driver='com.mysql.cj.jdbc.Driver')


def read_mysql(spark, table):
    return spark.read.format('jdbc').options(**jdbc_options()).option('dbtable', table).load()


def valid_bio(df):
    """Reject missing, malformed, non-finite and non-positive measurements."""
    for name in ('height', 'weight'):
        df = df.withColumn(name, F.trim(F.col(name).cast('string')).cast('double'))
        df = df.filter(F.col(name).isNotNull() & ~F.isnan(name)
                       & (F.col(name) > 0) & (F.col(name) < float('inf')))
    return df.withColumn('athlete_id', F.col('athlete_id').cast('long'))


def enrich(events, bio):
    e = events.withColumn('athlete_id', F.col('athlete_id').cast('long')).alias('e')
    b = bio.alias('b')
    return e.join(b, F.col('e.athlete_id') == F.col('b.athlete_id'), 'inner').select(
        F.col('e.sport').alias('sport'),
        F.when(F.col('e.medal').isNull() | (F.trim(F.col('e.medal')) == ''),
               F.lit('No medal')).otherwise(F.col('e.medal')).alias('medal'),
        F.col('b.sex').alias('sex'),
        F.col('e.country_noc').alias('country_noc'),
        F.col('b.height').alias('height'), F.col('b.weight').alias('weight'))


def averages(df):
    return df.groupBy(*GROUP_KEYS).agg(
        F.avg('height').alias('avg_height'), F.avg('weight').alias('avg_weight'),
        F.count('*').alias('event_count'))
