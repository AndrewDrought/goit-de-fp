"""Small executable checks for validation, join semantics and grouped averages."""
from pyspark.sql import functions as F, types as T
from common import spark_session, valid_bio, enrich, averages
from bronze_to_silver import clean_text


def main():
    spark = spark_session('test_transformations')
    try:
        schema = 'athlete_id string, sex string, height string, weight string'
        bio = spark.createDataFrame([
            ('1', 'Female', '170', '60'), ('2', 'Female', '180', '80'),
            ('3', 'Male', None, '75'), ('4', 'Male', '180', 'NaN'),
            ('5', 'Male', '180', '70-75'), ('6', 'Male', 'Infinity', '75'),
            ('7', 'Male', '-180', '75'), ('8', 'Male', '', '75'),
        ], schema)
        valid = valid_bio(bio)
        assert valid.count() == 2
        events = spark.createDataFrame([
            ('1', 'Swimming', None, 'UKR'), ('2', 'Swimming', '', 'UKR'),
            ('3', 'Swimming', 'Gold', 'UKR'), ('99', 'Swimming', 'Gold', 'UKR'),
        ], 'athlete_id string, sport string, medal string, country_noc string')
        row = averages(enrich(events, valid)).collect()
        assert len(row) == 1
        r = row[0]
        assert (r.avg_height, r.avg_weight, r.event_count) == (175.0, 70.0, 2)
        assert (r.sport, r.medal, r.sex, r.country_noc) == ('Swimming', 'No medal', 'Female', 'UKR')
        assert clean_text(None) is None
        assert clean_text(' Swimming! ') == 'Swimming'
        print('PASS: missing/malformed/non-finite values, join, no-medal grouping, averages and UDF')
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
