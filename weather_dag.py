import os
import sys
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator 

# Append the project source directory to system path to import your modules
sys.path.insert(0, os.path.abspath(os.path.dirname(__file__)))

# Import your existing pipeline functions from Part A
from source.extract import extract_raw_data
from source.transform import transform_data      # This file contains your transform & validation logic
from source.load import load_data                # This file handles database insertion

# Define default configuration arguments for the DAG
default_args = {
    'owner': 'Cyril',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Define the Master DAG Container
with DAG(
    dag_id='weather_data_pipeline_v1',
    default_args=default_args,
    description='Daily automated ETL weather data pipeline from Open-Meteo API',
    schedule_interval='@daily',                 # Configured to run daily
    start_date=datetime(2026, 6, 1),
    catchup=False,
    tags=['capstone', 'weather', 'etl'],
) as dag:
    
    # TASK DEFINITIONS
    
    def extract_task_wrapper(**kwargs):
        """Executes API data extraction and passes data forward via XComs"""
        raw_data = extract_raw_data()
        if not raw_data:
            raise ValueError("No data returned from API extraction.")
        kwargs['ti'].xcom_push(key='raw_weather_payload', value=raw_data)

    def transform_and_validate_task_wrapper(**kwargs):
        """Retrieves raw payload, runs the 10 transformations and validates metrics"""
        ti = kwargs['ti']
        raw_data = ti.xcom_pull(task_ids='extract_api_data', key='raw_weather_payload')
        
        # Executes your data cleaning, engineering, and structural schema partitioning
        transformed_tables = transform_data(raw_data)
        ti.xcom_push(key='transformed_weather_tables', value=transformed_tables)

    def load_database_task_wrapper(**kwargs):
        """Retrieves structured tables and writes them directly into SQLite database"""
        ti = kwargs['ti']
        cleaned_data = ti.xcom_pull(task_ids='transform_and_validate_data', key='transformed_weather_tables')
        
        # Loads data cleanly into the production target database
        load_data(cleaned_data)

    
    # AIRFLOW OPERATOR MAPPINGS
    
    task_extract = PythonOperator(
        task_id='extract_api_data',
        python_callable=extract_task_wrapper,
    )

    task_transform_validate = PythonOperator(
        task_id='transform_and_validate_data',
        python_callable=transform_and_validate_task_wrapper,
    )

    task_load = PythonOperator(
        task_id='load_database_targets',
        python_callable=load_database_task_wrapper,
    )
 
    # DEFINING THE TASK DEPENDENCIES (WORKFLOW ORDER)
    
    task_extract >> task_transform_validate >> task_load
