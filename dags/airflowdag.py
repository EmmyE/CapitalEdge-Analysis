from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
# Import the functions from your script file
from capitaledge_scripts import (
    extract_all, 
    transform_all_to_silver, 
    build_gold_layer, 
    load_gold_to_postgres
)

# 1. Define the Scheduling and Retry Logic
default_args = {
    'owner': 'bunmi',
    'depends_on_past': False,
    'start_date': datetime(2026, 4, 1), # The date Airflow starts looking for work
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,                       # Number of retries if a task fails
    'retry_delay': timedelta(minutes=5), # Time to wait between retries
}

# 2. Define the DAG Structure
with DAG(
    'capitaledge_market_pipeline',
    default_args=default_args,
    description='Daily Financial ETL for CapitalEdge Gold Layer',
    # Schedule: 10 PM ET, Mon-Fri (Market Close)
    schedule='0 22 * * 1-5', 
    catchup=False,
    tags=['finance', 'capitaledge']
) as dag:

    # Task 1: Extraction (Bronze Layer)
    t1 = PythonOperator(
        task_id='extract_all_bronze',
        python_callable=extract_all
    )

    # Task 2: Transformation (Silver Layer)
    t2 = PythonOperator(
        task_id='transform_to_silver',
        python_callable=transform_all_to_silver
    )

    # Task 3: Aggregation (Gold Layer)
    t3 = PythonOperator(
        task_id='build_gold_fact_table',
        python_callable=build_gold_layer
    )

    # Task 4: Database Loading
    t4 = PythonOperator(
        task_id='load_to_postgres',
        python_callable=load_gold_to_postgres
    )

    # 3. Define the Flow/Dependencies
    t1 >> t2 >> t3 >> t4