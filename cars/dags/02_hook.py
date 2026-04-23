from datetime import datetime
import json
import logging
import os

import pandas as pd

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from hooks import CarsHook


def _fetch_cars(conn_id: str, templates_dict: dict, batch_size: int = 1000, **_):
    logger = logging.getLogger(__name__)
    output_path = templates_dict["output_path"]

    logger.info("Fetching all cars from the API...")
    hook = CarsHook(conn_id=conn_id)
    cars = list(hook.get_cars(batch_size=batch_size))
    logger.info(f"Fetched {len(cars)} car records")

    output_dir = os.path.dirname(output_path)
    os.makedirs(output_dir, exist_ok=True)

    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(cars, f, ensure_ascii=False, indent=4)

    logger.info(f"Saved cars to {output_path}")


def clean_cars_data(templates_dict: dict, **_):
    logger = logging.getLogger(__name__)

    input_path = templates_dict["input_path"]
    output_path = templates_dict["output_path"]

    logger.info(f"Opening raw data file: {input_path}")

    with open(input_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    df = pd.DataFrame(data)

    logger.info(f"Initial number of rows: {len(df)}")

    # удаление пропусков
    df = df.dropna()

    # удаление дубликатов
    df = df.drop_duplicates()

    logger.info(f"Number of rows after cleaning: {len(df)}")

    # кодирование категориальных признаков
    categorical_columns = ["Fuel_type", "Transmission"]

    for col in categorical_columns:
        if col in df.columns:
            df[col] = df[col].astype("category").cat.codes

    output_dir = os.path.dirname(output_path)
    os.makedirs(output_dir, exist_ok=True)

    df.to_json(output_path, orient="records", force_ascii=False, indent=4)

    logger.info(f"Cleaned data saved to {output_path}")


with DAG(
    dag_id="02_hook",
    description="Fetches car data from the custom API using a custom hook.",
    start_date=datetime(2026, 2, 3),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
) as dag:

    fetch_task = PythonOperator(
        task_id="fetch_cars",
        python_callable=_fetch_cars,
        op_kwargs={"conn_id": "carsapi"},
        templates_dict={
            "output_path": "/data/custom_hook/cars.json",
        },
    )

    clean_task = PythonOperator(
        task_id="clean_cars_data",
        python_callable=clean_cars_data,
        templates_dict={
            "input_path": "/data/custom_hook/cars.json",
            "output_path": "/data/cleaned/cars_cleaned.json",
        },
    )

    fetch_task >> clean_task