FROM apache/airflow:3.1.8-python3.11
USER root
# Java is needed because our Spark jobs run inside the Airflow container
RUN apt-get update && apt-get install -y --no-install-recommends default-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
USER airflow
RUN pip install --no-cache-dir pyspark==3.5.3 delta-spark==3.2.1 python-dotenv faker pytest
ENV PYTHONPATH=/opt/airflow/project
