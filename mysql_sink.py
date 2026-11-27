"""Create the output table with explicit microsecond timestamp precision."""
import os
import re
from urllib.parse import urlsplit, unquote
import pymysql


def ensure_output_table():
    table = os.environ.get('MYSQL_OUTPUT_TABLE', 'athlete_avg_stats')
    if not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)?', table):
        raise ValueError('MYSQL_OUTPUT_TABLE must be a simple SQL table identifier')
    quoted = '.'.join(f'`{part}`' for part in table.split('.'))
    url = urlsplit(os.environ['MYSQL_JDBC_URL'].removeprefix('jdbc:'))
    db = pymysql.connect(host=url.hostname, port=url.port or 3306,
        user=os.environ['MYSQL_USER'], password=os.environ['MYSQL_PASSWORD'],
        database=unquote(url.path.lstrip('/')), charset='utf8mb4',
        init_command="SET time_zone='+00:00'")
    try:
        with db.cursor() as cur:
            cur.execute(f'''CREATE TABLE IF NOT EXISTS {quoted} (
                sport VARCHAR(255), medal VARCHAR(32), sex VARCHAR(32),
                country_noc VARCHAR(32), avg_height DOUBLE, avg_weight DOUBLE,
                event_count BIGINT, timestamp TIMESTAMP(6), batch_id BIGINT
            )''')
        db.commit()
    finally:
        db.close()
