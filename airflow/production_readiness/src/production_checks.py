import argparse
import csv
import json
import logging
import math
from datetime import datetime, date, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CONTRACTS = ROOT / "contracts"
QUARANTINE = ROOT / "quarantine"
REPORTS = ROOT / "reports"
LOGS = ROOT / "logs"

for folder in (QUARANTINE, REPORTS, LOGS):
    folder.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    filename=LOGS / "pipeline_alerts.log",
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)


def load_contract(source):
    path = CONTRACTS / f"{source}.json"
    with path.open(encoding="utf-8-sig") as f:
        return json.load(f)


def valid_type(value, expected, allow_empty=False):
    if value is None:
        return False

    if expected == "string":
        return isinstance(value, str) and (allow_empty or bool(value.strip()))

    if expected == "integer":
        if isinstance(value, bool):
            return False
        try:
            number = float(value)
            return math.isfinite(number) and number.is_integer()
        except (ValueError, TypeError):
            return False

    if expected == "number":
        try:
            return math.isfinite(float(value))
        except (ValueError, TypeError):
            return False

    if expected == "date":
        try:
            date.fromisoformat(str(value)[:10])
            return True
        except (ValueError, TypeError):
            return False

    if expected == "timestamp":
        return parse_timestamp(value) is not None

    return False


def parse_timestamp(value):
    if value is None or not str(value).strip():
        return None

    text = str(value).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"

    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None

    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)

    return parsed.astimezone(timezone.utc)


def validate_record(record, contract):
    errors = []
    required = contract.get("required", {})
    allow_empty = set(contract.get("allow_empty_fields", []))

    for field, expected in required.items():
        if field not in record:
            errors.append(f"missing required field: {field}")
        elif not valid_type(
            record[field],
            expected,
            allow_empty=field in allow_empty
        ):
            errors.append(f"invalid {expected} value: {field}")

    rules = contract.get("rules", {})

    for field in ("quantity", "unit_price", "price", "volume_24_h"):
        minimum = rules.get(f"{field}_min")
        if minimum is not None and field in record:
            try:
                value = float(record[field])
                if not math.isfinite(value) or value < minimum:
                    errors.append(f"{field} below minimum {minimum}")
            except (ValueError, TypeError):
                errors.append(f"invalid numeric value: {field}")

    allowed_products = rules.get("product_id_allowed")
    if allowed_products and record.get("product_id") not in allowed_products:
        errors.append("invalid product_id")

    allowed_statuses = rules.get("order_status_allowed")
    if allowed_statuses and record.get("order_status") not in allowed_statuses:
        errors.append("invalid order_status")

    return errors


def record_key(record, contract):
    fields = contract.get("dedupe_fields")

    if not fields:
        fields = contract.get("primary_key_fields")

    if not fields and contract.get("primary_key"):
        fields = [contract["primary_key"]]

    if not fields or any(field not in record for field in fields):
        return None

    values = [str(record[field]).strip() for field in fields]

    if any(not value for value in values):
        return None

    return tuple(values)


def check_freshness(records, contract):
    field = contract.get("freshness_field")
    if not field:
        return "NOT_CONFIGURED"

    timestamps = [
        parse_timestamp(record.get(field))
        for record in records
    ]

    if not timestamps or any(timestamp is None for timestamp in timestamps):
        return "FAIL"

    latest = max(timestamps)
    now = datetime.now(timezone.utc)
    age_seconds = (now - latest).total_seconds()

    if age_seconds < -60:
        return "FAIL"

    max_minutes = contract.get("freshness_max_minutes")
    if max_minutes is not None:
        return "PASS" if age_seconds <= max_minutes * 60 else "FAIL"

    max_days = contract.get("freshness_max_days")
    if max_days is not None:
        return "PASS" if age_seconds <= max_days * 86400 else "FAIL"

    return "NOT_CONFIGURED"


def run_checks(source, records, return_valid=False):
    contract = load_contract(source)
    valid = []
    rejected = []
    seen = set()
    duplicate_count = 0

    for index, record in enumerate(records, start=1):
        errors = validate_record(record, contract)
        key = record_key(record, contract)

        if key is not None:
            if key in seen:
                errors.append("duplicate record key")
                duplicate_count += 1
            else:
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

    freshness = check_freshness(records, contract)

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
        json.dumps(rejected, indent=2, default=str),
        encoding="utf-8"
    )

    (REPORTS / f"{source}_{stamp}.json").write_text(
        json.dumps(report, indent=2),
        encoding="utf-8"
    )

    if rejected or freshness == "FAIL":
        logging.error("ALERT %s | %s", source, json.dumps(report))
    else:
        logging.info("PASS %s | %s", source, json.dumps(report))

    print(json.dumps(report, indent=2))
    return (report, valid) if return_valid else report
def read_input(path):
    path = Path(path)

    if path.suffix.lower() == ".csv":
        with path.open(newline="", encoding="utf-8-sig") as f:
            csv.field_size_limit(50000000)
            return list(csv.DictReader(f))

    with path.open(encoding="utf-8-sig") as f:
        data = json.load(f)

    return data if isinstance(data, list) else [data]


def main():
    parser = argparse.ArgumentParser(
        description="Warehouse contract and quality validator"
    )
    parser.add_argument(
        "--source",
        required=True,
        choices=["baserow_orders", "coinbase_ticker", "email_threads"]
    )
    parser.add_argument("--input", required=True)
    args = parser.parse_args()

    report = run_checks(args.source, read_input(args.input))

    if (
        report["quality_status"] == "FAIL"
        or report["freshness_status"] == "FAIL"
    ):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
