FROM eclipse-temurin:11-jre-focal

RUN apt-get update && apt-get install -y wget procps python3 python3-pip && \
    wget -qO spark.tgz https://archive.apache.org/dist/spark/spark-3.4.1/spark-3.4.1-bin-hadoop3.tgz && \
    tar -xf spark.tgz && \
    mv spark-3.4.1-bin-hadoop3 /opt/spark && \
    rm spark.tgz && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV SPARK_HOME=/opt/spark
ENV PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin
ENV SPARK_MASTER_PORT=7077
ENV SPARK_MASTER_WEBUI_PORT=8080
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3

WORKDIR /opt/spark

CMD ["/bin/bash"]