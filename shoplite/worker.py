import logging
import os

from . import bus, db


def run(topic: str, group: str, handle) -> None:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"))
    bus.install_signal_handlers()
    db.init()
    bus.consume(topic, group, handle)
