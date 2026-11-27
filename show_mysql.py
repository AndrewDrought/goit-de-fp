"""Print the latest cumulative aggregate for each group from MySQL."""
import os
from urllib.parse import urlsplit, unquote
import pymysql
from tabulate import tabulate

if __name__ == '__main__':
    url = urlsplit(os.environ['MYSQL_JDBC_URL'].removeprefix('jdbc:'))
    db = pymysql.connect(host=url.hostname, port=url.port or 3306,
        user=os.environ['MYSQL_USER'], password=os.environ['MYSQL_PASSWORD'],
        database=unquote(url.path.lstrip('/')), init_command="SET time_zone='+00:00'")
    try:
        with db.cursor() as c:
            c.execute('''WITH versions AS (
                SELECT *, ROW_NUMBER() OVER (
                    PARTITION BY sport,medal,sex,country_noc
                    ORDER BY batch_id DESC, timestamp DESC) AS rn
                FROM athlete_avg_stats)
                SELECT sport,medal,sex,country_noc,ROUND(avg_height,3) avg_height,
                    ROUND(avg_weight,3) avg_weight,event_count,timestamp,batch_id
                FROM versions WHERE rn=1
                ORDER BY sport,medal,sex,country_noc LIMIT 10''')
            print(tabulate(c.fetchall(), headers=[x[0] for x in c.description], tablefmt='psql'))
    finally:
        db.close()
