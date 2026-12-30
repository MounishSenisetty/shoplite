import os
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

URL = os.environ.get("DATABASE_URL", "postgresql://shoplite:shoplite@localhost:5432/shoplite")


def connect() -> psycopg.Connection:
    # ponytail: one connection per request or message; add psycopg_pool when load needs it.
    return psycopg.connect(URL, row_factory=dict_row)


def init() -> None:
    with connect() as db:
        # Several services start at once; the lock stops them racing on CREATE TABLE.
        db.execute("SELECT pg_advisory_xact_lock(1)")
        db.execute(Path(__file__).with_name("schema.sql").read_text())
