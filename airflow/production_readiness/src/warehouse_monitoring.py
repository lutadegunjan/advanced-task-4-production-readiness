import json
from datetime import datetime, timezone
from pathlib import Path


def evaluate_warehouse(snapshot):
    alerts = []
    results = []

    def check(name, passed, detail):
        results.append({
            "check": name,
            "status": "PASS" if passed else "FAIL",
            "detail": detail,
        })
        if not passed:
            alerts.append({
                "severity": "CRITICAL",
                "check": name,
                "message": detail,
            })

    for source, metrics in snapshot.get("sources", {}).items():
        check(
            f"{source}.quality",
            metrics.get("quality_status") == "PASS",
            f"Quality status: {metrics.get('quality_status', 'MISSING')}",
        )

        freshness = metrics.get("freshness_minutes")
        maximum = metrics.get("freshness_limit_minutes")

        check(
            f"{source}.freshness",
            isinstance(freshness, (int, float))
            and isinstance(maximum, (int, float))
            and freshness <= maximum,
            f"Freshness {freshness} minutes; allowed maximum {maximum}",
        )

        bronze = metrics.get("bronze_count")
        silver = metrics.get("silver_count")

        if isinstance(bronze, int) and isinstance(silver, int):
            check(
                f"{source}.bronze_to_silver",
                bronze == silver,
                f"Bronze={bronze}; Silver={silver}",
            )

        silver = metrics.get("silver_count")
        gold_input = metrics.get("gold_input_count")

        if isinstance(silver, int) and isinstance(gold_input, int):
            check(
                f"{source}.silver_to_gold",
                silver == gold_input,
                f"Silver input={silver}; Gold input={gold_input}",
            )

    return {
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "overall_status": "PASS" if not alerts else "FAIL",
        "checks": results,
        "alerts": alerts,
        "alert_count": len(alerts),
    }


def main():
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", default="reports/monitoring_report.json")
    args = parser.parse_args()

    with open(args.input, encoding="utf-8-sig") as file:
        snapshot = json.load(file)

    report = evaluate_warehouse(snapshot)

    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2), encoding="utf-8-sig")

    print(json.dumps(report, indent=2))

    if report["overall_status"] != "PASS":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
