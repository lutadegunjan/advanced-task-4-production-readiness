# Advanced Task 4 - Production Readiness

## Scope
Data contracts, ingestion validation, quarantine, quality reporting, freshness monitoring and alert logging for email threads, Coinbase ticker and Baserow orders.

## Run
Python 3.10+
```powershell
python -m unittest discover -s tests -v
python src/production_checks.py --source baserow_orders --input data/baserow_orders.json
```

Input can be a JSON array/object or CSV file. Invalid records are written to `quarantine/`; run reports are written to `reports/`; alerts are written to `logs/pipeline_alerts.log`.

## Contracts
- Baserow: based on the inspected bronze.baserow_orders schema.
- Coinbase: based on the inspected bronze.coinbase_ticker metadata.
- Email: initial structural contract requiring thread_id; expand required fields after inspecting the original CSV header.

## Important integration status
The existing ClickHouse instance currently reports 133 broken Coinbase data parts and refuses table attachment. The validator and failure tests are independent of that warehouse issue. Live ClickHouse ingestion enforcement and alert delivery must be connected and verified before describing this as fully deployed.

## Quality controls
Required fields, types, numeric bounds, allowed values, duplicate primary keys, quarantine, quality status and freshness status.
