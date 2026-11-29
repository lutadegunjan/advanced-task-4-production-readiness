import argparse
import csv
import json
import logging
from datetime import datetime, date, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CONTRACTS = ROOT / "contracts"
QUARANTINE = ROOT / "quarantine"
REPORTS = ROOT / "reports"
LOGS = ROOT / "logs"

for folder in (QUARANTINE, REPORTS, LOGS):
    folder.mkdir(exist_ok=True)

logging.basicConfig(
    filename=LOGS / "pipeline_alerts.log",
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

def load_contract(source):
    path = CONTRACTS / f"{source}.json"
    with path.open(encoding="utf-8-sig") as f:
        return json.load(f)

def valid_type(value, expected):
    if value is None:
        return False
    if expected == "string":
        return isinstance(value, str) and bool(value.strip())
    if expected == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if expected == "number":
        try:
            return float(value) == float(value) and abs(float(value)) != float("inf")
        except (ValueError, TypeError):
            return False
    if expected == "date":
        try:
            date.fromisoformat(str(value)[:10])
            return True
        except ValueError:
            return False
    return False

def validate_record(record, contract):
    errors = []
    for field, expected in contract["required"].items():
        if field not in record:
            errors.append(f"missing required field: {field}")
        elif not valid_type(record[field], expected):
            errors.append(f"invalid {expected} value: {field}")

    rules = contract.get("rules", {})
    for field in ("quantity", "unit_price", "price", "volume_24_h"):
        minimum = rules.get(f"{field}_min")
        if minimum is not None and field in record:
            try:
                if float(record[field]) < minimum:
                    errors.append(f"{field} below minimum {minimum}")
            except (ValueError, TypeError):
                pass

    allowed = rules.get("order_status_allowed")
    if allowed and record.get("order_status") not in allowed:
        errors.append("invalid order_status")

    allowed_products = rules.get("product_id_allowed")
    if allowed_products and record.get("product_id") not in allowed_products:
        errors.append("invalid product_id")

    return errors

def parse_timestamp(value):
    if not value:
        return None
    try:
        text = str(value).replace("Z", "+00:00")
        parsed = datetime.fromisoformat(text)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed
    except ValueError:
        try:
            return datetime.combine(date.fromisoformat(str(value)[:10]), datetime.min.time(), tzinfo=timezone.utc)
        except ValueError:
            return None

def run_checks(source, records):
    contract = load_contract(source)
    valid, rejected = [], []
    seen = set()
    duplicate_count = 0

    for index, record in enumerate(records, start=1):
        errors = validate_record(record, contract)
        key = record.get(contract["primary_key"])

        if key is not None and key in seen:
            errors.append("duplicate primary key")
            duplicate_count += 1
        elif key is not None:
            seen.add(key)

        if errors:
            rejected.append({
                "source": source,
                "record_number": index,
                "record": record,
                "errors": errors,
                "quarantined_at": datetime.now(timezone.utc).isoformat()
            })
        else:
            valid.append(record)

    freshness = "NOT_CONFIGURED"
    freshness_field = contract.get("freshness_field")
    if freshness_field and records:
        timestamps = [parse_timestamp(r.get(freshness_field)) for r in valid]
        timestamps = [t for t in timestamps if t]
        if timestamps:
            latest = max(timestamps)
            age_seconds = (datetime.now(timezone.utc) - latest).total_seconds()
            limit = contract.get("freshness_max_minutes")
            if limit is not None:
                freshness = "PASS" if age_seconds <= limit * 60 else "FAIL"
            else:
                limit = contract.get("freshness_max_days", 30)
                freshness = "PASS" if age_seconds <= limit * 86400 else "FAIL"
        else:
            freshness = "FAIL"

    report = {
        "source": source,
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "input_records": len(records),
        "valid_records": len(valid),
        "quarantined_records": len(rejected),
        "duplicate_records": duplicate_count,
        "quality_status": "PASS" if not rejected else "FAIL",
        "freshness_status": freshness
    }

    stamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
    (QUARANTINE / f"{source}_{stamp}.json").write_text(
        json.dumps(rejected, indent=2), encoding="utf-8"
    )
    (REPORTS / f"{source}_{stamp}.json").write_text(
        json.dumps(report, indent=2), encoding="utf-8"
    )

    if rejected or freshness == "FAIL":
        logging.error("ALERT %s | %s", source, json.dumps(report))
    else:
        logging.info("PASS %s | %s", source, json.dumps(report))

    print(json.dumps(report, indent=2))
    return report

def read_input(path):
    path = Path(path)
    if path.suffix.lower() == ".csv":
        with path.open(newline="", encoding="utf-8-sig") as f:
            return list(csv.DictReader(f))
    with path.open(encoding="utf-8-sig") as f:
        data = json.load(f)
    return data if isinstance(data, list) else [data]

def main():
    parser = argparse.ArgumentParser(description="Warehouse contract and quality validator")
    parser.add_argument("--source", required=True, choices=[
        "baserow_orders", "coinbase_ticker", "email_threads"
    ])
    parser.add_argument("--input", required=True)
    args = parser.parse_args()
    report = run_checks(args.source, read_input(args.input))
    if report["quality_status"] == "FAIL" or report["freshness_status"] == "FAIL":
        raise SystemExit(1)

if __name__ == "__main__":
    main()
