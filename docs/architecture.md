# Architecture and limits

## Services

| Service | Consumes | Produces |
|---|---|---|
| api | HTTP | `orders.created` through a database outbox |
| payments | `orders.created` | `payments.completed` through the outbox |
| notifications | `payments.completed` | the receipt (a log line; no mail server) |
| safestream | `ingress-logs` | `egress-logs-clean`, `ingress-logs-dlq` |
| log-sink | `egress-logs-clean` | `clean_logs` table |

The card processor (`shoplite/gateway.py`) is a module, not a separate service.

## Behaviour under failure

- An order and its event are written in one transaction, so neither exists without the other.
- Delivery is at-least-once. A repeated payment event does nothing; a receipt can repeat.
- A business message that keeps failing goes to `<topic>.dlq`. A database outage is waited out.
- With SafeStream down, raw logs queue on `ingress-logs` (kept one day) and none are stored.

## Where personal data lives

PostgreSQL (customers), `ingress-logs` and `ingress-logs-dlq` (raw, one day), and the demo
console's memory. Business topics carry only order IDs and status.

## Known gaps

- **Names in free text.** SafeStream Enterprise 0.4.0 uses safestream-redactor 1.0.0, which did
  not redact "Dear Rohan Reddy," in our test. ShopLite redacts the whole `message` field with a
  rule in `deploy/field-rules.json`. A name in any other free-text field would get through.
- **Leak check** looks for known values and a few patterns. A pass is not proof of compliance.
- **Not production hardening:** one Kafka broker and one database, no TLS or Kafka
  authentication, no rate limiting, no backups, no schema migrations.
- Services write logs straight to Kafka. A real estate would often use a log shipper.
