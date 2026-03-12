from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime
import os
import shutil

from transform import silver_transform, gold_aggregation

input_path = "/opt/airflow/input"
bronze_path = "/opt/airflow/bronze"


# Task 1
def check_input_folder():

    if not os.listdir(input_path):
        raise ValueError("No files in input folder")


# Task 2
def move_to_bronze():

    os.makedirs(bronze_path, exist_ok=True)

    for file in os.listdir(input_path):
        shutil.copy(f"{input_path}/{file}", f"{bronze_path}/{file}")


default_args = {
    "start_date": datetime(2024,1,1)
}


with DAG(
    dag_id="local_lakehouse_pipeline",
    schedule=None,
    catchup=False,
    default_args=default_args
) as dag:


    task1 = PythonOperator(
        task_id="check_input_files",
        python_callable=check_input_folder
    )


    task2 = PythonOperator(
        task_id="move_to_bronze",
        python_callable=move_to_bronze
    )


    task3 = PythonOperator(
        task_id="silver_transform",
        python_callable=silver_transform
    )


    task4 = PythonOperator(
        task_id="gold_aggregation",
        python_callable=gold_aggregation
    )


    task1 >> task2 >> task3 >> task4