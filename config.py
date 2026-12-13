import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@127.0.0.1:5435/hw"
DEFAULT_REDIS_URL = "redis://127.0.0.1:6379/0"
DEFAULT_MODEL_DELAY_MIN_SECONDS = 0.1
DEFAULT_MODEL_DELAY_MAX_SECONDS = 6.0


def database_url() -> str:
    return os.environ.get("DATABASE_URL", DEFAULT_DATABASE_URL)


def redis_url() -> str:
    return os.environ.get("REDIS_URL", DEFAULT_REDIS_URL)


def model_delay_bounds() -> tuple[float, float]:
    min_delay = float(
        os.environ.get("MODEL_DELAY_MIN_SECONDS", str(DEFAULT_MODEL_DELAY_MIN_SECONDS))
    )
    max_delay = float(
        os.environ.get("MODEL_DELAY_MAX_SECONDS", str(DEFAULT_MODEL_DELAY_MAX_SECONDS))
    )
    return min_delay, max_delay
