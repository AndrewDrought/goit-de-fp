"""Part 2, stage 1. Download original CSV and write bronze Parquet."""
import argparse
from pathlib import Path
import requests
from common import TABLES, spark_session


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--data-root', default='data')
    args = p.parse_args()
    root = Path(args.data_root)
    (root / 'landing').mkdir(parents=True, exist_ok=True)
    spark = spark_session('landing_to_bronze')
    try:
        for table in TABLES:
            target = root / 'landing' / f'{table}.csv'
            # Етап 1. Оригінальний CSV із сервера GoIT.
            with requests.get(f'https://ftp.goit.study/neoversity/{table}.csv',
                              stream=True, timeout=(15, 180)) as response:
                response.raise_for_status()
                temp = target.with_suffix('.part')
                with temp.open('wb') as f:
                    for chunk in response.iter_content(1024 * 1024):
                        f.write(chunk)
                temp.replace(target)
            df = spark.read.option('header', True).option('multiLine', True).option('escape', '"').csv(str(target))
            df.write.mode('overwrite').parquet(str(root / 'bronze' / table))
            print(f'BRONZE {table} rows={df.count()}', flush=True)
            df.show(5, truncate=18)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
