"""Synthetic customers. Every name, number and address here is invented."""

import json
import logging
import os
import random
import secrets
import urllib.error
import urllib.request

from . import bus
from .leakcheck import TEST_CARDS

API = os.environ.get("API_URL", "http://localhost:8000")
RATE = float(os.environ.get("CUSTOMERS_PER_SECOND", "0.5"))
FIRST = ["Aarav", "Diya", "Ishaan", "Meera", "Rohan", "Ananya", "Kabir", "Nisha"]
LAST = ["Sharma", "Reddy", "Iyer", "Nair", "Gupta", "Menon", "Das", "Pillai"]


def customer() -> dict:
    first, last = random.choice(FIRST), random.choice(LAST)
    pin = f"69{random.randrange(10**4):04d}"
    return {
        "full_name": f"{first} {last}",
        # .invalid is reserved, so no address here can belong to a real person.
        "email": f"{first}.{last}.{secrets.token_hex(3)}@inbox.invalid".lower(),
        "phone": f"+91 9{random.randrange(10**8, 10**9)}",
        "address": f"{random.randrange(1, 200)} Temple Road, Kollam {pin}",
        "dob": f"{random.randrange(1960, 2005)}-0{random.randrange(1, 10)}-1{random.randrange(10)}",
        "password": "Pw!" + secrets.token_urlsafe(9),
    }


def call(path: str, body: dict, token: str = "") -> dict:
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(API + path, json.dumps(body).encode(), headers)
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.load(response)


def journey() -> None:
    person = customer()
    call("/api/register", person)
    token = call("/api/login", {"email": person["email"], "password": person["password"]})["token"]
    card = {
        "number": random.choice(TEST_CARDS),
        "expiry": "11/29",
        "cvv": str(random.randrange(100, 999)),
    }
    # Product 7 is above the gateway limit, so some payments are declined.
    product = random.choices(range(1, 8), weights=[5, 5, 5, 4, 3, 2, 1])[0]
    call("/api/orders", {"items": [{"product_id": product, "qty": 1}], "card": card}, token)


def broken_record() -> None:
    """A logger that crashed mid-write. SafeStream must dead-letter it, not pass it on."""
    bus.send(bus.INGRESS, f'{{"service":"api","email":"{customer()["email"]}","stack":"'.encode())
    bus.flush()


def main() -> None:
    logging.basicConfig(level="INFO")
    bus.install_signal_handlers()
    count = 0
    while not bus.stop.is_set():
        try:
            journey()
            count += 1
            if count % 20 == 0:
                broken_record()
        except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
            bus.out.warning("shop unavailable: %s", type(exc).__name__)
        bus.stop.wait(1 / RATE)


if __name__ == "__main__":
    main()
