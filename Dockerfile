FROM apache/airflow:2.7.1

USER root

# Install OpenJDK-11 (Required for Spark driver execution in container)
RUN apt-get update && \
    apt-get install -y openjdk-11-jdk ant && \
    apt-get clean;

# Download Postgres JDBC Driver (for Spark)
RUN curl -o /opt/airflow/postgresql-42.2.18.jar https://jdbc.postgresql.org/download/postgresql-42.2.18.jar

# Set JAVA_HOME
ENV JAVA_HOME /usr/lib/jvm/java-11-openjdk-amd64/
RUN export JAVA_HOME

USER airflow

# Install Python deps
COPY data_gen/requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt && \
    pip install --no-cache-dir apache-airflow-providers-docker apache-airflow-providers-cncf-kubernetes pyspark

# Copy Project Files
COPY --chown=airflow:root dags /opt/airflow/dags
COPY --chown=airflow:root data_gen /opt/airflow/data_gen

# Make data gen executable just in case
RUN chmod +x /opt/airflow/data_gen/generate_data.py
