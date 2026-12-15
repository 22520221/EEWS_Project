
import os
import re
import json
import socket

from pathlib import Path
from datetime import datetime, timezone

# ==========================================
# STORAGE CONFIGURATION
# ==========================================

BASE_DIR = Path(__file__).resolve().parent

DEFAULT_STORAGE_DIR = BASE_DIR / "storage" / "seismic"

STORAGE_DIR = Path(
    os.getenv("STORAGE_DIR", str(DEFAULT_STORAGE_DIR))
)

WORKER_ID = os.getenv("WORKER_ID", socket.gethostname())

WORKER_ID = re.sub(
    r"[^a-zA-Z0-9_-]",
    "_",
    WORKER_ID
)

if not WORKER_ID:
    raise ValueError("WORKER_ID khong hop le")

ENABLE_DEDUPLICATION = (
    os.getenv("ENABLE_DEDUPLICATION", "0") == "1"
)

# ==========================================
# VALIDATE EVENT
# ==========================================

def validate_event(event):

    if not isinstance(event, dict):
        raise ValueError("Event khong hop le")

    if not event.get("event_id"):
        raise ValueError("Event thieu event_id")


# ==========================================
# GET STORAGE FILE PATH
# ==========================================

def get_storage_path():

    STORAGE_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    current_date = datetime.now(
        timezone.utc
    ).strftime("%Y-%m-%d")

    file_name = f"{current_date}_{WORKER_ID}.jsonl"

    return STORAGE_DIR / file_name


# ==========================================
# FIND EXISTING EVENT
# ==========================================

def find_existing_event(event):

    event_id = event["event_id"]

    for file_path in sorted(STORAGE_DIR.rglob("*.jsonl")):

        with file_path.open("r", encoding="utf-8") as file:

            for line in file:

                stored = json.loads(line)

                if stored.get("event_id") != event_id:
                    continue

                # archived_at thay doi khi Kafka replay.
                # Cac truong du lieu con lai phai giong nhau.
                old_payload = {
                    k: v for k, v in stored.items()
                    if k != "archived_at"
                }

                new_payload = {
                    k: v for k, v in event.items()
                    if k != "archived_at"
                }

                if old_payload != new_payload:
                    raise ValueError(
                        f"Conflicting payload: {event_id}"
                    )

                return str(file_path)

    return None


# ==========================================
# SAVE MULTIPLE EVENTS
# ==========================================

def save_events(events):

    if not isinstance(events, (list, tuple)):
        raise ValueError("Danh sach event khong hop le")

    if not events:
        raise ValueError("Danh sach event rong")

    lines = []

    for event in events:

        validate_event(event)

        lines.append(
            json.dumps(
                event,
                ensure_ascii=False,
                allow_nan=False
            ) + "\n"
        )

    file_path = get_storage_path()

    with file_path.open("a", encoding="utf-8") as file:
        file.writelines(lines)

    return str(file_path)


# ==========================================
# SAVE SINGLE EVENT WITH DEDUPLICATION
# ==========================================

def save_event(event):

    if not ENABLE_DEDUPLICATION:
        return save_events([event])

    # Linux Container only.
    import fcntl

    validate_event(event)

    STORAGE_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    lock_path = STORAGE_DIR / ".dedup.lock"

    with lock_path.open("a+b") as lock_file:

        fcntl.flock(
            lock_file.fileno(),
            fcntl.LOCK_EX
        )

        try:

            existing_path = find_existing_event(event)

            if existing_path is not None:

                print(
                    f"DEDUPLICATION_HIT | "
                    f"Event ID: {event['event_id']} | "
                    f"Storage: {existing_path}",
                    flush=True
                )

                return existing_path

            return save_events([event])

        finally:

            fcntl.flock(
                lock_file.fileno(),
                fcntl.LOCK_UN
            )
