from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'attribution_pipeline',
    default_args=default_args,
    description='AdTech Attribution Pipeline (Generate -> Process)',
    schedule_interval=timedelta(days=1),
    start_date=datetime(2023, 1, 1),
    catchup=False,
)

# Task 1: Generate Data
# Runs the python script available in the container
generate_task = BashOperator(
    task_id='generate_mock_data',
    bash_command='python /opt/airflow/data_gen/generate_data.py',
    dag=dag,
)

# Task 2: Run Spark Job
# In K8s, we can submit directly from the Airflow pod to the Spark Master service.
# We need to ensure the spark-submit command targets the K8s service DNS.
spark_master = "spark://spark-master:7077"
script_path = "/opt/airflow/dags/spark_jobs/attribution_logic.py"
spark_submit_cmd = f"""
export SPARK_HOME=/opt/spark
export AWS_ACCESS_KEY_ID=minioadmin
export AWS_SECRET_ACCESS_KEY=minioadmin
export S3_ENDPOINT=http://minio:9000

$SPARK_HOME/bin/spark-submit \
  --master {spark_master} \
  --conf spark.hadoop.fs.s3a.endpoint=$S3_ENDPOINT \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider \
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.executor.memory=2g \
  --conf spark.executor.cores=1 \
  --conf spark.network.timeout=300s \
  --conf spark.executor.heartbeatInterval=60s \
  --conf spark.driver.host=$(hostname -i) \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --jars /opt/airflow/postgresql-42.2.18.jar,/opt/airflow/hadoop-aws-3.3.4.jar,/opt/airflow/aws-java-sdk-bundle-1.12.262.jar \
  {script_path}
"""

spark_submit_task = BashOperator(
    task_id='run_spark_attribution',
    bash_command=spark_submit_cmd,
    dag=dag,
)

generate_task >> spark_submit_task

