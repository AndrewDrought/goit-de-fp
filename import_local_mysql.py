"""Populate empty local source tables with the official GoIT datasets."""
import csv
import itertools
import os
from pathlib import Path
import pymysql
import requests
from common import TABLES


def main():
    # This helper is for an isolated local MySQL, not the shared course database.
    host = os.environ.get('LOCAL_MYSQL_HOST', '127.0.0.1')
    port = int(os.environ.get('LOCAL_MYSQL_PORT', '3306'))
    db = pymysql.connect(host=host, port=port, user=os.environ['MYSQL_USER'],
                         password=os.environ['MYSQL_PASSWORD'], charset='utf8mb4')
    landing = Path(os.environ.get('FP_DATA_ROOT', 'data')) / 'landing'
    landing.mkdir(parents=True, exist_ok=True)
    try:
        with db.cursor() as cur:
            # olympic_dataset is initialized by the MySQL container.
            cur.execute('USE olympic_dataset')
            for table in TABLES:
                path = landing / f'{table}.csv'
                with requests.get(f'https://ftp.goit.study/neoversity/{table}.csv',
                                  stream=True, timeout=(15, 180)) as response:
                    response.raise_for_status()
                    with path.open('wb') as f:
                        for chunk in response.iter_content(1024 * 1024):
                            f.write(chunk)
                with path.open(encoding='utf-8-sig', newline='') as f:
                    reader = csv.reader(f)
                    columns = next(reader)
                    cur.execute(f'CREATE TABLE IF NOT EXISTS olympic_dataset.{table} (' +
                                ', '.join(f'`{c}` TEXT' for c in columns) + ')')
                    cur.execute(f'SELECT COUNT(*) FROM olympic_dataset.{table}')
                    if cur.fetchone()[0]:
                        print(f'{table} already populated; skipping import')
                        continue
                    sql = f'INSERT INTO olympic_dataset.{table} VALUES (' + ','.join(['%s'] * len(columns)) + ')'
                    total = 0
                    while rows := list(itertools.islice(reader, 2000)):
                        cur.executemany(sql, [tuple(v or None for v in r) for r in rows])
                        total += len(rows)
                    db.commit()
                    print(table, total)
    finally:
        db.close()


if __name__ == '__main__':
    main()
