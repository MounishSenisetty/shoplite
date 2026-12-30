"""Storefront and public API, plus the outbox relay that publishes business events."""

import hashlib
import hmac
import logging
import os
import secrets
import threading
from contextlib import asynccontextmanager
from datetime import date
from pathlib import Path

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, PlainTextResponse
from psycopg.errors import UniqueViolation
from psycopg.types.json import Jsonb
from pydantic import BaseModel, Field

from . import bus, db, gateway

STATIC = Path(__file__).with_name("static")
counters = {"registrations": 0, "logins": 0, "orders": 0}


def relay_once(conn) -> int:
    """Publish unsent outbox rows. Rows are marked only after Kafka acknowledges."""
    with conn.transaction():
        rows = conn.execute(
            "SELECT id, topic, key, payload::text AS payload FROM outbox "
            "WHERE sent_at IS NULL ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED"
        ).fetchall()
        for row in rows:
            bus.send(row["topic"], row["payload"].encode(), key=row["key"])
        if rows:
            bus.flush()
            conn.execute(
                "UPDATE outbox SET sent_at = now() WHERE id = ANY(%s)", [[r["id"] for r in rows]]
            )
    return len(rows)


def relay() -> None:
    while not bus.stop.is_set():
        try:
            with db.connect() as conn:
                while not bus.stop.is_set():
                    if not relay_once(conn):
                        conn.commit()
                        bus.stop.wait(0.3)
        except Exception as exc:
            bus.out.error("outbox relay: %s", type(exc).__name__)
            bus.stop.wait(2)


@asynccontextmanager
async def lifespan(_: FastAPI):
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"))
    db.init()
    bus.stop.clear()
    thread = threading.Thread(target=relay, daemon=True)
    thread.start()
    yield
    bus.stop.set()
    thread.join(5)
    bus.flush()


app = FastAPI(title="ShopLite", lifespan=lifespan)


class Register(BaseModel):
    full_name: str = Field(min_length=2, max_length=80)
    email: str = Field(pattern=r"^[^@\s]+@[^@\s]+\.[a-z]+$", max_length=120)
    phone: str = Field(pattern=r"^\+?[0-9 -]{8,16}$")
    address: str = Field(min_length=5, max_length=200)
    dob: date
    password: str = Field(min_length=8, max_length=128)


class Login(BaseModel):
    email: str = Field(max_length=120)
    password: str = Field(max_length=128)


class Item(BaseModel):
    product_id: int
    qty: int = Field(ge=1, le=10)


class Card(BaseModel):
    number: str = Field(pattern=r"^[0-9]{13,19}$")
    expiry: str = Field(pattern=r"^(0[1-9]|1[0-2])/[0-9]{2}$")
    cvv: str = Field(pattern=r"^[0-9]{3,4}$")


class Order(BaseModel):
    items: list[Item] = Field(min_length=1, max_length=20)
    card: Card


def password_hash(password: str, salt: bytes) -> bytes:
    return hashlib.scrypt(password.encode(), salt=salt, n=2**14, r=8, p=1)


def token_hash(token: str) -> bytes:
    return hashlib.sha256(token.encode()).digest()


def client_ip(request: Request) -> str:
    return request.client.host if request.client else "unknown"


def current_user(request: Request) -> dict:
    header = request.headers.get("authorization", "")
    with db.connect() as conn:
        user = conn.execute(
            "SELECT u.* FROM sessions s JOIN users u ON u.id = s.user_id "
            "WHERE s.token_hash = %s AND s.expires_at > now()",
            [token_hash(header.removeprefix("Bearer "))],
        ).fetchone()
    if not user:
        raise HTTPException(401, "Please sign in")
    return user


@app.post("/api/register", status_code=201)
def register(body: Register, request: Request):
    # The kind of debug line that ships to production and stays there.
    bus.log("api", "register_request", body=body.model_dump(), client_ip=client_ip(request))
    salt = secrets.token_bytes(16)
    loyalty = f"SL-{secrets.randbelow(10**8):08d}"
    try:
        with db.connect() as conn:
            conn.execute(
                "INSERT INTO users (full_name, email, phone, address, dob, loyalty_number, "
                "password_hash, salt) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
                [body.full_name, body.email.lower(), body.phone, body.address, body.dob,
                 loyalty, password_hash(body.password, salt), salt],
            )  # fmt: skip
    except UniqueViolation:
        raise HTTPException(409, "That email is already registered") from None
    counters["registrations"] += 1
    return {"loyalty_number": loyalty}


@app.post("/api/login")
def login(body: Login, request: Request):
    with db.connect() as conn:
        user = conn.execute("SELECT * FROM users WHERE email = %s", [body.email.lower()]).fetchone()
        # Hash even for unknown users so response time does not reveal which emails exist.
        digest = password_hash(body.password, user["salt"] if user else b"0" * 16)
        if not user or not hmac.compare_digest(digest, user["password_hash"]):
            bus.log("api", "login_failed", email=body.email, password=body.password,
                    client_ip=client_ip(request))  # fmt: skip
            raise HTTPException(401, "Wrong email or password")
        token = "slt_" + secrets.token_urlsafe(32)
        conn.execute(
            "INSERT INTO sessions (token_hash, user_id) VALUES (%s, %s)",
            [token_hash(token), user["id"]],
        )
    counters["logins"] += 1
    bus.log("api", "login_ok", username=user["email"], session_token=token,
            client_ip=client_ip(request))  # fmt: skip
    return {"token": token, "full_name": user["full_name"]}


@app.get("/api/products")
def products():
    with db.connect() as conn:
        return conn.execute("SELECT id, name, price, stock FROM products ORDER BY id").fetchall()


@app.post("/api/orders", status_code=201)
def create_order(body: Order, request: Request, user: dict = Depends(current_user)):
    bus.log("api", "checkout_request", headers={"authorization": request.headers["authorization"]},
            body=body.model_dump(), customer={"full_name": user["full_name"],
            "email": user["email"], "loyalty_number": user["loyalty_number"]},
            client_ip=client_ip(request))  # fmt: skip
    with db.connect() as conn:
        total = 0
        # Sorted so two checkouts lock product rows in the same order (no deadlock).
        for item in sorted(body.items, key=lambda i: i.product_id):
            row = conn.execute(
                "UPDATE products SET stock = stock - %s WHERE id = %s AND stock >= %s "
                "RETURNING price",
                [item.qty, item.product_id, item.qty],
            ).fetchone()
            if not row:
                raise HTTPException(409, f"Product {item.product_id} is unavailable")
            total += row["price"] * item.qty
        card = body.card
        token, last4 = gateway.tokenize(card.number, card.expiry, card.cvv, user["full_name"])
        order_id = conn.execute(
            "INSERT INTO orders (user_id, total, items, card_token, card_last4) "
            "VALUES (%s,%s,%s,%s,%s) RETURNING id",
            [user["id"], total, Jsonb([i.model_dump() for i in body.items]), token, last4],
        ).fetchone()["id"]
        # Same transaction as the order: the event cannot be lost or invented.
        conn.execute(
            "INSERT INTO outbox (topic, key, payload) VALUES ('orders.created', %s, %s)",
            [str(order_id), Jsonb({"order_id": order_id})],
        )
    counters["orders"] += 1
    return {"order_id": order_id, "total": total, "status": "pending"}


@app.get("/api/orders")
def my_orders(user: dict = Depends(current_user)):
    with db.connect() as conn:
        return conn.execute(
            "SELECT id, total, status, card_last4, created_at FROM orders "
            "WHERE user_id = %s ORDER BY id DESC LIMIT 20",
            [user["id"]],
        ).fetchall()


@app.get("/healthz")
def healthz():
    return {"ok": True}


@app.get("/readyz")
def readyz():
    with db.connect() as conn:
        conn.execute("SELECT 1")
    return {"ok": True}


@app.get("/metrics", response_class=PlainTextResponse)
def metrics():
    return "".join(f"shoplite_{name}_total {value}\n" for name, value in counters.items())


@app.get("/")
def storefront():
    return FileResponse(STATIC / "store.html")
