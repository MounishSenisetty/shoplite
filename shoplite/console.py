"""Demo console: raw and clean records side by side.

It shows unredacted data by design. Keep it on localhost and never ship it to a
real environment. Raw records are held in memory only, never stored.
"""

import logging
import os
import re
import threading
import urllib.request
from collections import OrderedDict
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse

from . import bus, leakcheck

KEEP = 200
METRICS_URL = os.environ.get("SAFESTREAM_METRICS_URL", "http://localhost:9400/metrics")
EVENT_ID = re.compile(r"evt-\d{12}")
pairs: OrderedDict[str, dict] = OrderedDict()
lock = threading.Lock()


def remember(side: str, raw: bytes) -> None:
    line = raw.decode(errors="replace")
    match = EVENT_ID.search(line)
    if not match:
        return
    with lock:
        pairs.setdefault(match[0], {"id": match[0]})[side] = line
        while len(pairs) > KEEP:
            pairs.popitem(last=False)


def parse_metrics(text: str) -> dict[str, float]:
    lines = (line.rsplit(" ", 1) for line in text.splitlines() if line.startswith("safestream_"))
    return {name: float(value) for name, value in lines}


@asynccontextmanager
async def lifespan(_: FastAPI):
    logging.basicConfig(level="INFO")
    bus.stop.clear()
    for side, topic in (("raw", bus.INGRESS), ("clean", bus.EGRESS)):
        threading.Thread(
            target=bus.consume,
            args=(
                topic,
                f"console-{side}-{os.getpid()}",
                lambda v, s=side: remember(s, v),
                "latest",
            ),
            daemon=True,
        ).start()
    yield
    bus.stop.set()


app = FastAPI(title="SafeStream demo console", lifespan=lifespan)


@app.get("/")
def page():
    return FileResponse(Path(__file__).with_name("static") / "console.html")


@app.get("/api/records")
def records():
    with lock:
        return list(pairs.values())[::-1][:30]


@app.get("/api/stats")
def stats():
    try:
        with urllib.request.urlopen(METRICS_URL, timeout=2) as response:
            return {"up": True, "metrics": parse_metrics(response.read().decode())}
    except OSError:
        return {"up": False, "metrics": {}}


@app.get("/api/leaks")
def leaks():
    return leakcheck.check()
