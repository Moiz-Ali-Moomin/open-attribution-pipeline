FROM apache/airflow:2.7.1

USER root

# Install OpenJDK-11 (Required for Spark driver execution in container)
RUN apt-get update && \
    apt-get install -y openjdk-11-jdk ant && \
    apt-get clean;

# Download Postgres JDBC Driver
RUN curl -sL https://jdbc.postgresql.org/download/postgresql-42.2.18.jar -o /opt/airflow/postgresql-42.2.18.jar

# Download Hadoop AWS and AWS SDK Bundle for S3A support (Spark 3.5.0 comes with Hadoop 3.3.x)
RUN curl -sL https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar -o /opt/airflow/hadoop-aws-3.3.4.jar
RUN curl -sL https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar -o /opt/airflow/aws-java-sdk-bundle-1.12.262.jar

# Set JAVA_HOME
ENV JAVA_HOME /usr/lib/jvm/java-11-openjdk-amd64/
RUN export JAVA_HOME

# Install Spark 3.5.8 explicitly (as root before switching to airflow user)
ENV SPARK_VERSION=3.5.8
ENV SPARK_HOME=/opt/spark
ENV PATH=$SPARK_HOME/bin:$PATH

RUN set -ex; \
    SPARK_URL_MAIN="https://downloads.apache.org/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz"; \
    SPARK_URL_ARCHIVE="https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz"; \
    curl -fSL "$SPARK_URL_MAIN" -o /tmp/spark.tgz || curl -fSL "$SPARK_URL_ARCHIVE" -o /tmp/spark.tgz; \
    tar -xf /tmp/spark.tgz -C /opt; \
    mv /opt/spark-${SPARK_VERSION}-bin-hadoop3 /opt/spark; \
    rm /tmp/spark.tgz

USER airflow

# Install Python deps
COPY data_gen/requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt && \
    pip install --no-cache-dir apache-airflow-providers-docker apache-airflow-providers-cncf-kubernetes pyspark==3.5.8

# Copy Project Files
COPY --chown=airflow:root dags /opt/airflow/dags
COPY --chown=airflow:root data_gen /opt/airflow/data_gen

# Make data gen executable just in case
RUN chmod +x /opt/airflow/data_gen/generate_data.py
