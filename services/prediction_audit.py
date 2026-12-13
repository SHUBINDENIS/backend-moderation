import json
import logging
from datetime import UTC, datetime
from pathlib import Path

logger = logging.getLogger(__name__)


def write_prediction_audit(path: Path, item_id: int, is_violation: bool, endpoint: str) -> None:
    record = {
        "timestamp": datetime.now(UTC).isoformat(),
        "item_id": item_id,
        "is_violation": is_violation,
        "endpoint": endpoint,
    }
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as log:
            log.write(json.dumps(record) + "\n")
    except OSError:
        logger.exception("Could not write prediction audit record")
