"""Download the pinned JDBC and Spark Kafka dependencies from Maven Central."""
from pathlib import Path
import requests

ARTIFACTS = [
    'com/mysql/mysql-connector-j/8.0.32/mysql-connector-j-8.0.32.jar',
    'org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar',
    'org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar',
    'org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar',
    'org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar',
]

if __name__ == '__main__':
    target = Path('jars')
    target.mkdir(exist_ok=True)
    for artifact in ARTIFACTS:
        response = requests.get('https://repo.maven.apache.org/maven2/' + artifact, timeout=120)
        response.raise_for_status()
        path = target / artifact.rsplit('/', 1)[1]
        path.write_bytes(response.content)
        print(path)
