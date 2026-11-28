import logging
import os
from urllib.parse import urlsplit

import duckdb
import pendulum
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

# Конфігурація DAG
OWNER = "yk.mukomel"
DAG_ID = "raw_from_api_to_s3"

# Таблиці в DAG
LAYER = "raw"
SOURCE = "earthquake"


LONG_DESCRIPTION = """
# LONG DESCRIPTION
"""

SHORT_DESCRIPTION = "SHORT DESCRIPTION"

args = {
    "owner": OWNER,
    "start_date": pendulum.datetime(2025, 5, 1, tz="Europe/Kiev"),
    "catchup": True,
    "retries": 3,
    "retry_delay": pendulum.duration(hours=1),
}


def get_dates(**context) -> tuple[str, str]:
    """"""
    start_date = context["data_interval_start"].format("YYYY-MM-DD")
    end_date = context["data_interval_end"].format("YYYY-MM-DD")

    return start_date, end_date


def get_and_transfer_api_data_to_s3(**context):
    """"""

    access_key = os.environ["S3_ACCESS_KEY"]
    secret_key = os.environ["S3_SECRET_KEY"]
    endpoint_url = os.environ["S3_ENDPOINT_URL"]
    endpoint = urlsplit(endpoint_url if "://" in endpoint_url else f"http://{endpoint_url}")

    start_date, end_date = get_dates(**context)
    logging.info(f"💻 Start load for dates: {start_date}/{end_date}")
    con = duckdb.connect()
    con.sql("SET TIMEZONE='UTC'; INSTALL httpfs; LOAD httpfs; SET s3_url_style = 'path';")
    con.execute("SET s3_endpoint = ?", [endpoint.netloc])
    con.execute("SET s3_access_key_id = ?", [access_key])
    con.execute("SET s3_secret_access_key = ?", [secret_key])
    con.execute("SET s3_use_ssl = ?", [endpoint.scheme == "https"])
    url = f'https://earthquake.usgs.gov/fdsnws/event/1/query?format=csv&starttime={start_date}&endtime={end_date}'

    con.sql(
        f"""

        COPY
        (
            SELECT
                *
            FROM
                read_csv_auto('{url}') AS res
        ) TO 's3://prod/{LAYER}/{SOURCE}/{start_date}/{start_date}_00-00-00.gz.parquet';

        """,
    )

    con.close()
    logging.info(f"✅ Download for date success: {start_date}")


def main(call_func):
    with DAG(
            dag_id=DAG_ID,
            schedule_interval="0 5 * * *",
            default_args=args,
            tags=["s3", "raw"],
            description=SHORT_DESCRIPTION,
            concurrency=1,
            max_active_tasks=1,
            max_active_runs=1,
    ) as dag:
        dag.doc_md = LONG_DESCRIPTION

        start = EmptyOperator(
            task_id="start",
        )

        method = PythonOperator(
            task_id="get_and_transfer_api_data_to_s3",
            python_callable=call_func,
        )

        end = EmptyOperator(
            task_id="end",
        )

        start >> method >> end

    return dag


dag = main(call_func=get_and_transfer_api_data_to_s3)
