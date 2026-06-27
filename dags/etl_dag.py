from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from datetime import datetime, timedelta
import boto3
import os

# Import custom scripts
from scripts.data_generator import generate_events
from scripts.load_postgres import load_to_postgres

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 10, 20),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def dq_check_silver(**kwargs):
    """
    Checks if the Silver partition for the given logical date exists and is not empty.
    """
    execution_date = kwargs['ds']
    s3_client = boto3.client(
        's3',
        endpoint_url='http://minio:9000',
        aws_access_key_id=os.environ.get('MINIO_ROOT_USER', 'minioadmin'),
        aws_secret_access_key=os.environ.get('MINIO_ROOT_PASSWORD', 'minioadmin')
    )
    bucket = 'silver'
    prefix = f'events_data/event_date={execution_date}/'
    
    response = s3_client.list_objects_v2(Bucket=bucket, Prefix=prefix)
    
    if 'Contents' not in response or len(response['Contents']) == 0:
        raise Exception(f"DQ Check failed: No data found in silver layer for {execution_date}")
    
    print(f"DQ Check passed: Found {len(response['Contents'])} files in silver layer for {execution_date}")

with DAG(
    'batch_etl_pipeline',
    default_args=default_args,
    description='End-to-end Medallion architecture ETL',
    schedule_interval='@daily',
    catchup=False,
) as dag:

    # Task 1: Generate Raw Data
    generate_task = PythonOperator(
        task_id='generate_raw_data',
        python_callable=generate_events,
        op_kwargs={'execution_date_str': '{{ ds }}'}
    )

    # Task 2: Bronze to Silver Spark ETL
    bronze_to_silver_task = SparkSubmitOperator(
        task_id='bronze_to_silver_etl',
        application='/opt/airflow/jobs/bronze_to_silver.py',
        conn_id='spark_default', 
        application_args=['--execution-date', '{{ ds }}'],
        jars='/opt/airflow/jobs/hadoop-aws-3.3.4.jar,/opt/airflow/jobs/aws-java-sdk-bundle-1.12.262.jar',
        conf={'spark.master': 'spark://spark-master:7077'}
    )

    # Task 3: Intermediate Data Quality Check
    dq_check_task = PythonOperator(
        task_id='dq_check_silver',
        python_callable=dq_check_silver,
        provide_context=True
    )

    # Task 4: Silver to Gold Spark ETL
    silver_to_gold_task = SparkSubmitOperator(
        task_id='silver_to_gold_etl',
        application='/opt/airflow/jobs/silver_to_gold.py',
        conn_id='spark_default',
        application_args=['--execution-date', '{{ ds }}'],
        jars='/opt/airflow/jobs/hadoop-aws-3.3.4.jar,/opt/airflow/jobs/aws-java-sdk-bundle-1.12.262.jar',
        conf={'spark.master': 'spark://spark-master:7077'}
    )

    # Task 5: Load Gold to Postgres
    load_postgres_task = PythonOperator(
        task_id='load_gold_to_postgres',
        python_callable=load_to_postgres,
        op_kwargs={'execution_date_str': '{{ ds }}'}
    )

    # Define dependencies
    generate_task >> bronze_to_silver_task >> dq_check_task >> silver_to_gold_task >> load_postgres_task