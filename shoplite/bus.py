"""Kafka: business events between services, and the application log stream.

Application logs go to the ingress topic *raw*, personal data and all, the way
a real estate leaks it. SafeStream Enterprise cleans them downstream.
"""

import json
import logging
import os
import secrets
import signal
import threading
from datetime import UTC, datetime
from xml.sax.saxutils import escape, quoteattr

import psycopg
from confluent_kafka import Consumer, Producer

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
INGRESS = os.environ.get("INGRESS_TOPIC", "ingress-logs")
EGRESS = os.environ.get("EGRESS_TOPIC", "egress-logs-clean")
ATTEMPTS = 3

out = logging.getLogger("shoplite")
stop = threading.Event()
_producer: Producer | None = None
_lock = threading.Lock()


def producer() -> Producer:
    global _producer
    with _lock:
        if _producer is None:
            _producer = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True})
        return _producer


def send(topic: str, value: bytes, key: str | None = None, **kwargs) -> None:
    producer().produce(topic, value, key=key, **kwargs)
    producer().poll(0)


def flush() -> None:
    if producer().flush(10):
        raise RuntimeError("Kafka did not acknowledge all messages")


def _envelope(service: str, event: str) -> dict:
    # stdout carries no payload: raw data lives only on the access-controlled ingress topic.
    out.info("%s %s", service, event)
    return {
        "event_id": f"evt-{secrets.randbelow(10**12):012d}",
        "time": datetime.now(UTC).isoformat(timespec="milliseconds"),
        "service": service,
        "event": event,
    }


def log(service: str, event: str, **fields) -> None:
    """One JSON log record, deliberately containing whatever the caller passes."""
    record = _envelope(service, event) | fields
    send(INGRESS, json.dumps(record, default=str).encode())


def log_xml(service: str, event: str, **fields: object) -> None:
    """The legacy payment gateway only speaks XML."""
    head = " ".join(f"{k}={quoteattr(v)}" for k, v in _envelope(service, event).items())
    body = "".join(f"<{k}>{escape(str(v))}</{k}>" for k, v in fields.items())
    send(INGRESS, f"<Event {head}>{body}</Event>".encode())


def install_signal_handlers() -> None:
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())


def _process(value: bytes, topic: str, handle) -> bool:
    """True once the message is handled or dead-lettered; False if we are shutting down first."""
    failures = 0
    while not stop.is_set():
        try:
            handle(value)
            return True
        except psycopg.OperationalError:
            # The database is away. Dead-lettering would strand the order, so wait it out.
            out.error("%s: database unavailable, retrying", topic)
            stop.wait(2)
        except Exception as exc:  # one bad message must not stop the partition
            failures += 1
            out.error("%s attempt %d failed: %s", topic, failures, type(exc).__name__)
            if failures >= ATTEMPTS:
                send(f"{topic}.dlq", value)
                return True
            stop.wait(failures)
    return False


def consume(topic: str, group: str, handle, offset: str = "earliest") -> None:
    """At-least-once loop. A message that keeps failing goes to <topic>.dlq."""
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": group,
            "enable.auto.commit": False,
            "auto.offset.reset": offset,
            "topic.metadata.refresh.interval.ms": 5000,
        }
    )
    consumer.subscribe([topic])
    try:
        while not stop.is_set():
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                out.warning("consume %s: %s", topic, msg.error())
                continue
            if _process(msg.value(), topic, handle):
                flush()
                consumer.commit(msg, asynchronous=False)
    finally:
        consumer.close()
