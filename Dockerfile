FROM apache/airflow:2.10.5-python3.12
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/project /opt/project-data /opt/checkpoints \
    && chown -R airflow:root /opt/project /opt/project-data /opt/checkpoints
USER airflow
COPY --chown=airflow:root requirements.txt /opt/project/requirements.txt
RUN pip install --no-cache-dir "apache-airflow==2.10.5" -r /opt/project/requirements.txt
WORKDIR /opt/project
COPY --chown=airflow:root download_jars.py /opt/project/download_jars.py
RUN python download_jars.py
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV SPARK_LOCAL_IP=127.0.0.1
ENV PYTHONUNBUFFERED=1
ENV JAVA_TOOL_OPTIONS=-XX:ActiveProcessorCount=2
COPY --chown=airflow:root *.py /opt/project/
COPY --chown=airflow:root run_spark.sh /opt/project/run_spark.sh
