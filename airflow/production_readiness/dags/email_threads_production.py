import csv
import os
import uuid
from datetime import datetime

import clickhouse_connect
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator

from production_readiness.src.production_checks import run_checks


TARGET_TABLE = "bronze.email_thread_details"
EMAIL_CSV_PATH = os.environ.get(
    "EMAIL_CSV_PATH",
    "/opt/airflow/data/email_thread_details.csv",
)


def load_email_threads():
    csv.field_size_limit(50_000_000)

    with open(EMAIL_CSV_PATH, newline="", encoding="utf-8-sig") as file:
        records = list(csv.DictReader(file))

    if not records:
        raise RuntimeError("Email CSV is empty; refusing warehouse load")

    report, valid = run_checks(
        "email_threads",
        records,
        return_valid=True,
    )

    if report["quarantined_records"] > 0 or not valid:
        raise RuntimeError(
            f"Email validation failed: {report['quarantined_records']} "
            "records quarantined. Bronze load aborted."
        )

    data = [
        [
            r["thread_id"],
            r["subject"],
            r["timestamp"],
            r["from"],
            r["to"],
            r["body"],
        ]
        for r in valid
    ]

    client = clickhouse_connect.get_client(
        host=Variable.get("CLICKHOUSE_HOST"),
        port=int(Variable.get("CLICKHOUSE_PORT")),
        username=Variable.get("CLICKHOUSE_USER"),
        password=Variable.get("CLICKHOUSE_PASSWORD"),
        connect_timeout=15,
        send_receive_timeout=300,
    )

    stage = f"bronze.email_thread_details_stage_{uuid.uuid4().hex[:12]}"

    try:
        db = client.query(
            "SELECT engine FROM system.databases WHERE name='bronze'"
        ).result_rows

        if not db or db[0][0] != "Atomic":
            raise RuntimeError(
                "Bronze database is missing or not Atomic; safe exchange refused"
            )

        exists = client.query(
            "SELECT count() FROM system.tables "
            "WHERE database='bronze' AND name='email_thread_details'"
        ).result_rows[0][0] > 0

        if exists:
            client.command(f"CREATE TABLE {stage} AS {TARGET_TABLE}")
        else:
            client.command(f"""
                CREATE TABLE {stage}
                (
                    thread_id String,
                    subject String,
                    raw_timestamp String,
                    sender String,
                    recipient String,
                    body String
                )
                ENGINE = MergeTree
                ORDER BY (thread_id, raw_timestamp)
            """)

        client.insert(
            stage,
            data,
            column_names=[
                "thread_id", "subject", "raw_timestamp",
                "sender", "recipient", "body",
            ],
        )

        staged = client.query(f"SELECT count() FROM {stage}").result_rows[0][0]
        if staged != len(data):
            raise RuntimeError(
                f"Email staging mismatch: expected {len(data)}, got {staged}"
            )

        if exists:
            client.command(f"EXCHANGE TABLES {TARGET_TABLE} AND {stage}")
        else:
            client.command(f"RENAME TABLE {stage} TO {TARGET_TABLE}")

        print({
            "source": "email_threads",
            "validated_records": len(valid),
            "staged_records": staged,
            "load_status": "SUCCESS",
        })

    finally:
        client.close()


with DAG(
    dag_id="email_threads_production_ready",
    start_date=datetime(2026, 9, 25),
    schedule="@daily",
    catchup=False,
    tags=["task4", "production-readiness", "email"],
) as dag:
    ingest = PythonOperator(
        task_id="validate_and_safely_load_email_threads",
        python_callable=load_email_threads,
        retries=1,
    )
