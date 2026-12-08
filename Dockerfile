FROM apache/airflow:3.1.5

# Java is required by Spark
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# pyspark and confluent-kafka must be installed as the airflow user
USER airflow
RUN pip install --no-cache-dir pyspark==4.3.0 confluent-kafka==2.16.2