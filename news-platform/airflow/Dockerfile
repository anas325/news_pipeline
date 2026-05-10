FROM apache/airflow:2.9.3-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential curl default-jre-headless docker.io \
    && rm -rf /var/lib/apt/lists/*

USER airflow

RUN pip install --no-cache-dir \
        apache-airflow-providers-docker==3.12.1 \
        apache-airflow-providers-apache-spark==4.8.1 \
        apache-airflow-providers-postgres==5.11.1 \
        apache-airflow-providers-amazon==8.25.0 \
        kafka-python==2.0.2 \
        boto3==1.34.140 \
        great-expectations==0.18.19 \
        psycopg2-binary==2.9.9
