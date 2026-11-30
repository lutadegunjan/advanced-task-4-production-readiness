try:
    from .production_checks import run_checks
except ImportError:
    from production_checks import run_checks

from datetime import date


def extract_choice(value):
    if isinstance(value, dict):
        return value.get("value")
    return value


def normalize_baserow_row(row):
    return {
        "order_id": row.get("Order ID"),
        "customer_name": row.get("Customer Name"),
        "product": row.get("Product"),
        "category": extract_choice(row.get("Category")),
        "quantity": row.get("Quantity"),
        "unit_price": row.get("Unit Price"),
        "order_status": extract_choice(row.get("Order Status")),
        "order_date": row.get("Order Date"),
    }


def validate_baserow_rows(rows):
    normalized = [normalize_baserow_row(row) for row in rows]
    return run_checks("baserow_orders", normalized, return_valid=True)


def to_clickhouse_rows(valid_records):
    return [
        [
            r["order_id"],
            r["customer_name"],
            r["product"],
            r["category"],
            int(r["quantity"]),
            float(r["unit_price"]),
            r["order_status"],
            date.fromisoformat(str(r["order_date"])[:10]),
        ]
        for r in valid_records
    ]
