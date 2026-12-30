"""Needs PostgreSQL (DATABASE_URL). Kafka is replaced by a list."""

import json
import os
from xml.etree import ElementTree

import pytest
from fastapi.testclient import TestClient

from shoplite import api, bus, db, leakcheck, loadgen, payments

sent: list[tuple[str, bytes]] = []


@pytest.fixture(autouse=True)
def no_kafka(monkeypatch):
    sent.clear()
    monkeypatch.setattr(bus, "send", lambda topic, value, key=None: sent.append((topic, value)))
    monkeypatch.setattr(bus, "flush", lambda: None)
    monkeypatch.setattr(api, "relay", lambda: None)


@pytest.fixture
def client():
    with TestClient(api.app) as c:
        yield c


def sign_up(client):
    person = loadgen.customer()
    assert client.post("/api/register", json=person).status_code == 201
    login = client.post("/api/login", json={k: person[k] for k in ("email", "password")})
    return person, {"Authorization": f"Bearer {login.json()['token']}"}


def stock(product_id):
    with db.connect() as conn:
        return conn.execute("SELECT stock FROM products WHERE id=%s", [product_id]).fetchone()[
            "stock"
        ]


def order(client, auth, product_id, qty=1):
    card = {"number": leakcheck.TEST_CARDS[0], "expiry": "11/29", "cvv": "321"}
    body = {"items": [{"product_id": product_id, "qty": qty}], "card": card}
    return client.post("/api/orders", json=body, headers=auth)


def outbox_status(order_id):
    with db.connect() as conn:
        api.relay_once(conn)
        return conn.execute("SELECT status FROM orders WHERE id=%s", [order_id]).fetchone()[
            "status"
        ]


def test_auth_is_required_and_wrong_password_rejected(client):
    person, _ = sign_up(client)
    assert client.get("/api/orders").status_code == 401
    assert (
        client.post("/api/login", json={"email": person["email"], "password": "nope"}).status_code
        == 401
    )
    assert client.post("/api/register", json=person).status_code == 409


def test_paid_order_is_charged_once(client):
    _, auth = sign_up(client)
    order_id = order(client, auth, 1).json()["order_id"]
    event = json.dumps({"order_id": order_id}).encode()
    payments.handle(event)
    sent.clear()
    payments.handle(event)  # redelivery
    assert sent == []
    assert outbox_status(order_id) == "paid"


def test_declined_order_restocks(client):
    _, auth = sign_up(client)
    before = stock(7)
    order_id = order(client, auth, 7).json()["order_id"]
    payments.handle(json.dumps({"order_id": order_id}).encode())
    assert outbox_status(order_id) == "declined"
    assert stock(7) == before


def test_logs_really_do_leak(client):
    """The demo is pointless if the shop stops logging the data."""
    person, auth = sign_up(client)
    order(client, auth, 1)
    raw = b"\n".join(value for topic, value in sent if topic == bus.INGRESS).decode()
    for secret in (person["password"], person["email"], person["phone"], leakcheck.TEST_CARDS[0]):
        assert secret in raw


def test_xml_log_is_well_formed():
    bus.log_xml("legacy-gateway", "tokenize", CardHolder="A <&> B")
    assert ElementTree.fromstring(sent[-1][1]).findtext("CardHolder") == "A <&> B"


def test_failing_message_is_dead_lettered():
    def boom(_):
        raise ValueError

    bus.stop.clear()
    assert bus._process(b"x", "orders.created", boom)
    assert sent == [("orders.created.dlq", b"x")]


def test_leak_check_finds_values_and_patterns():
    lines = ['{"a":"bob@inbox.invalid"}', '{"cvv":"123"}', '{"ok":1}']
    assert leakcheck.find_leaks(lines, {"email": {"bob@inbox.invalid"}}) == {"email": 1, "cvv": 1}


@pytest.mark.skipif(not os.environ.get("REDACTION_CONTRACT"), reason="needs safestream-enterprise")
def test_safestream_cleans_every_shop_record(client):
    from pathlib import Path

    from safestream_enterprise.parsers.json_ast import StructuredRedactor
    from safestream_enterprise.rules import FieldRulesFile

    person, auth = sign_up(client)
    order_id = order(client, auth, 1).json()["order_id"]
    payments.handle(json.dumps({"order_id": order_id}).encode())
    from shoplite import notifications

    notifications.handle(json.dumps({"order_id": order_id, "status": "paid"}).encode())
    rules = FieldRulesFile.model_validate_json(Path("deploy/field-rules.json").read_text())
    redactor = StructuredRedactor(field_rules=rules.effective_rules())
    clean = [redactor.redact_line(v, strict=True).text for t, v in sent if t == bus.INGRESS]
    values = {k: {person[k]} for k in ("full_name", "email", "phone", "address", "password")}
    values["card_number"] = set(leakcheck.TEST_CARDS)
    assert leakcheck.find_leaks(clean, values) == {}
