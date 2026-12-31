"""
CityPulse mobility pipeline.
"""
from datetime import datetime, timedelta, timezone
import logging

try:
    from airflow.sdk import DAG
except ImportError:
    from airflow import DAG

try:
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:
    from airflow.operators.python import PythonOperator

from citypulse_pipeline_utils import (
    extract_weather, extract_mobility, transform_and_validate,
    load_to_warehouse, generate_insights, train_demand_model,
    record_validation_failure_demo, task_failure_alert,
)

logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "citypulse_data_engineering_team",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": task_failure_alert,
}


def extract_weather_task():
    output_path = extract_weather()
    logger.info("Weather extraction output: %s", output_path)
    return output_path


def extract_mobility_task():
    output_path = extract_mobility()
    logger.info("Mobility extraction output: %s", output_path)
    return output_path


def transform_task(ti, **kwargs):
    weather_path = ti.xcom_pull(task_ids="extract_weather_data")
    mobility_path = ti.xcom_pull(task_ids="extract_mobility_data")
    result = transform_and_validate(weather_path, mobility_path)
    logger.info("Clean datasets validated and written: %s", result)
    return result


def load_task(ti, **kwargs):
    clean_paths = ti.xcom_pull(task_ids="transform_and_validate_data")
    result = load_to_warehouse(clean_paths)
    logger.info("Warehouse row counts after idempotent load: %s", result)
    return result


def insights_task():
    return generate_insights()


def model_task():
    return train_demand_model()


def validation_demo_task():
    return record_validation_failure_demo()


with DAG(
    dag_id="citypulse_mobility_pipeline",
    description="CityPulse ETL, PostgreSQL analytics, and demand model using PythonOperator.",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 12, 28, tzinfo=timezone.utc),
    schedule=None,  # Modern equivalent of schedule_interval=None in the course slides.
    catchup=False,
    max_active_runs=1,
    tags=["citypulse", "data-engineering", "postgresql", "batch"],
) as dag:

    extract_weather_data = PythonOperator(
        task_id="extract_weather_data",
        python_callable=extract_weather_task,
    )

    extract_mobility_data = PythonOperator(
        task_id="extract_mobility_data",
        python_callable=extract_mobility_task,
    )

    transform_and_validate_data = PythonOperator(
        task_id="transform_and_validate_data",
        python_callable=transform_task,
    )

    load_warehouse = PythonOperator(
        task_id="load_warehouse",
        python_callable=load_task,
    )

    generate_mobility_insights = PythonOperator(
        task_id="generate_mobility_insights",
        python_callable=insights_task,
    )

    train_demand_model_task = PythonOperator(
        task_id="train_demand_model",
        python_callable=model_task,
    )

    validation_failure_demo = PythonOperator(
        task_id="validation_failure_demo",
        python_callable=validation_demo_task,
    )

    extract_weather_data >> transform_and_validate_data
    extract_mobility_data >> transform_and_validate_data
    transform_and_validate_data >> load_warehouse
    load_warehouse >> generate_mobility_insights
    load_warehouse >> train_demand_model_task
    # validation_failure_demo is intentionally independent of the ETL chain.
