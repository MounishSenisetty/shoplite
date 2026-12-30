"""Did any personal data reach the log store? Ground truth is the customer database."""

import re

from . import db

# Public test card numbers: the only ones the traffic generator uses. Never stored by the shop.
TEST_CARDS = ["4111111111111111", "5555555555554444", "4012888888881881"]
PATTERNS = {
    "session_token": re.compile(r"slt_[A-Za-z0-9_-]{20,}"),
    "password": re.compile(r"Pw![A-Za-z0-9_-]{8,}"),  # shape used by the traffic generator
    "cvv": re.compile(r'(?:"cvv":\s*"?|<CVV>)\d{3,4}'),
}


def find_leaks(lines: list[str], values: dict[str, set[str]]) -> dict[str, int]:
    """Count, per category, the records that still contain a sensitive value."""
    found: dict[str, int] = {}
    for line in lines:
        for kind, wanted in values.items():
            if any(v in line for v in wanted):
                found[kind] = found.get(kind, 0) + 1
        for kind, pattern in PATTERNS.items():
            if pattern.search(line):
                found[kind] = found.get(kind, 0) + 1
    return found


def check(limit: int = 5000) -> dict:
    with db.connect() as conn:
        users = conn.execute("SELECT full_name, email, phone, address FROM users").fetchall()
        lines = [
            r["line"]
            for r in conn.execute(
                "SELECT line FROM clean_logs ORDER BY id DESC LIMIT %s", [limit]
            ).fetchall()
        ]
    values = {k: {u[k] for u in users} for k in ("full_name", "email", "phone", "address")}
    values["card_number"] = set(TEST_CARDS)
    return {"records_checked": len(lines), "leaks": find_leaks(lines, values)}


if __name__ == "__main__":
    import json
    import sys

    result = check(limit=1_000_000)
    print(json.dumps(result, indent=2))
    sys.exit(1 if result["leaks"] or not result["records_checked"] else 0)
