import json
import logging
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from uuid import uuid4

trace_id = ContextVar("trace_id", default="-")
logger = logging.getLogger("moderation")


@contextmanager
def trace(value: str | None):
    token = trace_id.set(value or uuid4().hex)
    try:
        yield trace_id.get()
    finally:
        trace_id.reset(token)


class JsonFormatter(logging.Formatter):
    def format(self, record):
        return json.dumps({
            "time": self.formatTime(record, "%Y-%m-%dT%H:%M:%S"),
            "level": record.levelname,
            "trace_id": trace_id.get(),
            "message": super().format(record),
        }, ensure_ascii=False)


def configure_logging(process: str) -> None:
    if logger.handlers:
        return
    Path("logs").mkdir(exist_ok=True)
    handler = logging.FileHandler(f"logs/{process}.log", encoding="utf-8")
    handler.setFormatter(JsonFormatter())
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    logger.propagate = False
