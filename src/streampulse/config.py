"""Central configuration defaults for StreamPulse."""
from __future__ import annotations

from pathlib import Path

# src/streampulse/config.py -> project root is three levels up
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
DATA_DIR = PROJECT_ROOT / "data"
BROKER_LOG_DIR = DATA_DIR / "broker_log"
DB_PATH = PROJECT_ROOT / "db" / "streampulse.db"
REPORTS_DIR = PROJECT_ROOT / "reports"
LOGS_DIR = PROJECT_ROOT / "logs"

DEFAULT_TOPIC = "retail-events"
DEFAULT_GROUP = "stream-processor"
DEFAULT_WINDOW_SECONDS = 60
DEFAULT_ALLOWED_LATENESS_SECONDS = 30
DEFAULT_MAX_RETRIES = 3

LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"
