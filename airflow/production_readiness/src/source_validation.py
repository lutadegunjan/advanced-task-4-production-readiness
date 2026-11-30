try:
    from .production_checks import run_checks
except ImportError:
    from production_checks import run_checks


def validate_email_records(records):
    return run_checks("email_threads", records, return_valid=True)


def validate_coinbase_records(records):
    return run_checks("coinbase_ticker", records, return_valid=True)
