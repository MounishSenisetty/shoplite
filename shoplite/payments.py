"""orders.created -> charge the card -> payments.completed."""

import json

from psycopg.types.json import Jsonb

from . import bus, db, gateway


def handle(raw: bytes) -> None:
    order_id = json.loads(raw)["order_id"]
    with db.connect() as conn:
        # FOR UPDATE + status check makes redelivery a no-op.
        order = conn.execute(
            "SELECT o.*, u.email, u.phone FROM orders o JOIN users u ON u.id = o.user_id "
            "WHERE o.id = %s AND o.status = 'pending' FOR UPDATE OF o",
            [order_id],
        ).fetchone()
        if not order:
            return
        ok = gateway.charge(order["card_token"], order["total"], order["email"])
        status = "paid" if ok else "declined"
        conn.execute("UPDATE orders SET status = %s WHERE id = %s", [status, order_id])
        if not ok:
            for item in order["items"]:
                conn.execute(
                    "UPDATE products SET stock = stock + %s WHERE id = %s",
                    [item["qty"], item["product_id"]],
                )
        conn.execute(
            "INSERT INTO outbox (topic, key, payload) VALUES ('payments.completed', %s, %s)",
            [str(order_id), Jsonb({"order_id": order_id, "status": status})],
        )
    bus.log("payments", f"payment_{status}", order_id=order_id, amount=order["total"],
            contact={"email": order["email"], "phone": order["phone"]},
            card_last4=order["card_last4"])  # fmt: skip


if __name__ == "__main__":
    from .worker import run

    run("orders.created", "payments", handle)
