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
# We need the postgres driver. We downloaded it to /opt/airflow/postgresql-42.2.18.jar in Dockerfile
driver_path = "/opt/airflow/postgresql-42.2.18.jar"

spark_submit_cmd = f"""
export SPARK_HOME=$(python -c "import pyspark; print(pyspark.__path__[0])")
$SPARK_HOME/bin/spark-submit \
  --master {spark_master} \
  --jars {driver_path} \
  {script_path}
"""

spark_submit_task = BashOperator(
    task_id='run_spark_attribution',
    bash_command=spark_submit_cmd,
    dag=dag,
)

generate_task >> spark_submit_task

