"""payments.completed -> "send" the receipt. No mail server: the send is the log line."""

import json

from . import bus, db


def handle(raw: bytes) -> None:
    event = json.loads(raw)
    with db.connect() as conn:
        user = conn.execute(
            "SELECT u.* FROM orders o JOIN users u ON u.id = o.user_id WHERE o.id = %s",
            [event["order_id"]],
        ).fetchone()
    if not user:
        raise LookupError("order not found")
    bus.log(
        "notifications", "receipt_sent", to=user["email"],
        # Free text: no field name to go by, so only content detection can catch these.
        message=(
            f"Dear {user['full_name']}, order {event['order_id']} is {event['status']}. "
            f"We will call {user['phone']} or write to {user['email']}."
        ),
    )  # fmt: skip


if __name__ == "__main__":
    from .worker import run

    run("payments.completed", "notifications", handle)
