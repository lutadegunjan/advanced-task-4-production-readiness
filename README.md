# Advanced Task 4 - Warehouse Production Readiness

## Objective
Add production-readiness controls for the email threads, Coinbase BTC-USD ticker, and Baserow orders pipelines.

## Implemented
- JSON data contracts for all three sources.
- Ingestion validation for required fields, types, numeric bounds, allowed values, and duplicate keys.
- Invalid-record quarantine and validation reports.
- Email validation against the six-column source structure: 21,684 records checked, zero rejected.
- Baserow ingestion validation before warehouse conversion.
- Warehouse quality, freshness, and Bronze-to-Silver-to-Gold reconciliation checks.
- Critical alert generation when monitoring checks fail.
- Deliberate failure fixture producing five critical alerts.

## Tests
Run: `python -m unittest discover -s tests -v`
Latest verified result: 13 tests passed.

## Run validation
`python src/production_checks.py --source baserow_orders --input data/baserow_orders.json`

## Run monitoring demonstration
`python airflow/production_readiness/src/warehouse_monitoring.py --input demo/deliberate_failure_snapshot.json --output reports/deliberate_failure_monitoring.json`
The demonstration uses a synthetic failure snapshot, not live warehouse metrics. A failing result and non-zero exit code are expected.

## Deployment status and limitations
- Airflow production DAG files are implemented and syntax-checked, but have not been deployed or executed.
- Coinbase NiFi validation is documented; the live NiFi flow has not been modified or verified.
- Monitoring currently evaluates a JSON metrics snapshot; direct ClickHouse metric collection and external alert delivery are not connected.
- The existing ClickHouse instance has reported 133 broken Coinbase data parts and a table-attachment failure.
- Therefore, this repository demonstrates production-readiness controls and tests, not a fully deployed production environment.

## Repository contents
- `contracts/`: source data contracts.
- `src/`: validation and quarantine framework.
- `airflow/production_readiness/`: production DAGs and monitoring helpers.
- `docs/`: monitoring matrix and NiFi validation specification.
- `tests/`: automated validation and monitoring tests.
- `demo/`: deliberate failure test input.
