import json
import logging
from datetime import datetime, timezone
from pathlib import Path

AUDIT_LOG = Path("logs/predictions.jsonl")
logger = logging.getLogger(__name__)


def log_prediction(item_id: int, result: bool, endpoint: str) -> None:
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "item_id": item_id,
        "result": result,
        "endpoint": endpoint,
    }
    try:
        AUDIT_LOG.parent.mkdir(exist_ok=True)
        with AUDIT_LOG.open("a", encoding="utf-8") as log:
            log.write(json.dumps(record) + "\n")
    except OSError:
        logger.exception("Не удалось записать результат модерации в аудит")
