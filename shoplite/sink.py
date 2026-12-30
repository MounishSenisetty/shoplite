"""Log store loader. It reads the clean topic only."""

from . import bus, db


def handle(raw: bytes) -> None:
    with db.connect() as conn:
        conn.execute("INSERT INTO clean_logs (line) VALUES (%s)", [raw.decode()])


if __name__ == "__main__":
    from .worker import run

    run(bus.EGRESS, "log-sink", handle)
