import os
from pathlib import Path


COORD_PORT = int(os.getenv("COORD_PORT", "8000"))
AIRLINE_PORT = int(os.getenv("AIRLINE_PORT", "8001"))
HOTEL_PORT = int(os.getenv("HOTEL_PORT", "8002"))
COORDINATOR_TIMEOUT = float(os.getenv("COORDINATOR_TIMEOUT", "5.0"))
CHAOS_DELAY_MS = int(os.getenv("CHAOS_DELAY_MS", "1500"))
DECISION_RETRY_INTERVAL = float(os.getenv("DECISION_RETRY_INTERVAL", "1.0"))
RECOVERY_POLL_INTERVAL = float(os.getenv("RECOVERY_POLL_INTERVAL", "1.0"))
BIND_HOST = os.getenv("BIND_HOST", "127.0.0.1")
STORAGE_DIR = Path(os.getenv("STORAGE_DIR", "./storage"))
COORD_URL = os.getenv("COORD_URL", "http://localhost:8000").rstrip("/")
AIRLINE_URL = os.getenv("AIRLINE_URL", "http://localhost:8001").rstrip("/")
HOTEL_URL = os.getenv("HOTEL_URL", "http://localhost:8002").rstrip("/")
