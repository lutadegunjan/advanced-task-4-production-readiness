from datetime import datetime
from urllib.parse import urlparse
import os
import uuid

import requests
import clickhouse_connect

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator

from production_readiness.src.baserow_ingestion import (
    validate_baserow_rows,
    to_clickhouse_rows,
)


BASEROW_URL = (
    "https://api.baserow.io/api/database/rows/table/"
    "1226173/?user_field_names=true&size=200"
)

TARGET_TABLE = "bronze.baserow_orders"


def fetch_all_baserow_rows():
    token = os.environ.get("BASEROW_TOKEN")
    if not token:
        raise RuntimeError("BASEROW_TOKEN environment variable is missing")

    headers = {"Authorization": f"Token {token}"}
    url = BASEROW_URL
    rows = []

    while url:
        parsed = urlparse(url)
        if parsed.scheme != "https" or parsed.hostname != "api.baserow.io":
            raise RuntimeError("Rejected unexpected Baserow pagination URL")

        response = requests.get(url, headers=headers, timeout=30)
        response.raise_for_status()
        payload = response.json()

        page = payload.get("results")
        if not isinstance(page, list):
            raise RuntimeError("Baserow response has no valid results array")

        rows.extend(page)
        url = payload.get("next")

    if not rows:
        raise RuntimeError("Baserow returned zero records; refusing warehouse load")

    return rows


def load_baserow_orders():
    raw_rows = fetch_all_baserow_rows()

    report, valid_records = validate_baserow_rows(raw_rows)

    if report["quarantined_records"] > 0:
        raise RuntimeError(
            f"Validation rejected {report['quarantined_records']} records. "
            "Quarantine report created; warehouse load aborted."
        )

    if not valid_records:
        raise RuntimeError("No valid records available for warehouse load")

    data = to_clickhouse_rows(valid_records)

    client = clickhouse_connect.get_client(
        host=Variable.get("CLICKHOUSE_HOST"),
        port=int(Variable.get("CLICKHOUSE_PORT")),
        username=Variable.get("CLICKHOUSE_USER"),
        password=Variable.get("CLICKHOUSE_PASSWORD"),
        connect_timeout=15,
        send_receive_timeout=120,
    )

    stage_table = f"bronze.baserow_orders_stage_{uuid.uuid4().hex[:12]}"

    try:
        db_info = client.query(
            "SELECT engine FROM system.databases WHERE name = 'bronze'"
        ).result_rows

        if not db_info:
            raise RuntimeError("Bronze database does not exist; refusing to create it")

        if db_info[0][0] != "Atomic":
            raise RuntimeError(
                f"Bronze database engine is {db_info[0][0]}, not Atomic. "
                "Safe table exchange is not verified; load aborted."
            )

        target_exists = bool(client.query(
            "SELECT count() FROM system.tables "
            "WHERE database = 'bronze' AND name = 'baserow_orders'"
        ).result_rows[0][0])

        if target_exists:
            client.command(
                f"CREATE TABLE {stage_table} AS {TARGET_TABLE}"
            )
        else:
            client.command(f"""
                CREATE TABLE {stage_table}
                (
                    order_id String,
                    customer_name String,
                    product String,
                    category String,
                    quantity Int64,
                    unit_price Float64,
                    order_status String,
                    order_date Date
                )
                ENGINE = MergeTree
                ORDER BY order_id
            """)

        client.insert(
            stage_table,
            data,
            column_names=[
                "order_id", "customer_name", "product", "category",
                "quantity", "unit_price", "order_status", "order_date",
            ],
        )

        staged_count = client.query(
            f"SELECT count() FROM {stage_table}"
        ).result_rows[0][0]

        if staged_count != len(data):
            raise RuntimeError(
                f"Staging reconciliation failed: expected {len(data)}, "
                f"found {staged_count}"
            )

        if target_exists:
            client.command(
                f"EXCHANGE TABLES {TARGET_TABLE} AND {stage_table}"
            )
        else:
            client.command(
                f"RENAME TABLE {stage_table} TO {TARGET_TABLE}"
            )

        print({
            "source": "baserow_orders",
            "validated_records": len(valid_records),
            "staged_records": staged_count,
            "target": TARGET_TABLE,
            "load_status": "SUCCESS",
        })

    finally:
        client.close()


with DAG(
    dag_id="baserow_orders_production_ready",
    start_date=datetime(2026, 9, 25),
    schedule="@daily",
    catchup=False,
    tags=["task4", "production-readiness", "baserow"],
) as dag:

    ingest_and_validate = PythonOperator(
        task_id="fetch_validate_and_safely_load_baserow",
        python_callable=load_baserow_orders,
        retries=1,
    )
