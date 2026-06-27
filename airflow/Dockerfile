FROM python:3.10-slim-bullseye

USER root

# Install system dependencies for build and runtime, including Java JRE and procps
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libpq-dev \
    openjdk-11-jre-headless \
    curl \
    procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Set up Java Home and Spark Home environment paths
ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
ENV SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:${PATH}"

# Install lightweight Spark binary architecture distribution package for local client submission utilities
RUN curl -sL "https://archive.apache.org/dist/spark/spark-3.4.1/spark-3.4.1-bin-hadoop3.tgz" | tar -xz -C /tmp/ && \
    mkdir -p /opt/spark && \
    mv /tmp/spark-3.4.1-bin-hadoop3/* /opt/spark/ && \
    rm -rf /tmp/spark-3.4.1-bin-hadoop3

# Install Airflow, Spark, and providers with constraints to fix pendulum issues
RUN pip install --no-cache-dir "apache-airflow==2.7.0" \
    apache-airflow-providers-apache-spark \
    pyspark==3.4.1 \
    boto3 \
    pandas \
    fastparquet \
    psycopg2-binary \
    pyarrow \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.7.0/constraints-3.10.txt"

# Create airflow user framework
RUN useradd -ms /bin/bash -u 50000 airflow && \
    mkdir -p /opt/airflow/jobs && \
    mkdir -p /opt/airflow/dags && \
    mkdir -p /opt/airflow/logs && \
    mkdir -p /opt/airflow/plugins

# COPY the jobs directly into the image to bypass Windows mounting permission blocks
COPY ./jobs/ /opt/airflow/jobs/

# Set explicit read/execute permissions across files and fix ownership
RUN chmod -R 755 /opt/airflow/jobs && \
    chown -R airflow:root /opt/airflow /opt/spark

USER airflow
WORKDIR /opt/airflow

# Set default env vars for Airflow CLI
ENV AIRFLOW_HOME=/opt/airflow

CMD ["airflow", "standalone"]