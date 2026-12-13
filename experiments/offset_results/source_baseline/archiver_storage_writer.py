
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

DEFAULT_STORAGE_DIR = (
    BASE_DIR / "storage" / "seismic"
)

STORAGE_DIR = Path(
    os.getenv(
        "STORAGE_DIR",
        str(DEFAULT_STORAGE_DIR)
    )
)

WORKER_ID = os.getenv(
    "WORKER_ID",
    socket.gethostname()
)

# Chuan hoa ten worker de su dung trong ten file
WORKER_ID = re.sub(
    r"[^a-zA-Z0-9_-]",
    "_",
    WORKER_ID
)

if not WORKER_ID:
    raise ValueError("WORKER_ID khong hop le")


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

    file_name = (
        f"{current_date}"
        f"_{WORKER_ID}.jsonl"
    )

    return STORAGE_DIR / file_name


# ==========================================
# SAVE MULTIPLE EVENTS
# ==========================================

def save_events(events):
    """
    Luu mot lo su kien vao file JSONL
    rieng cua worker.
    """

    if not isinstance(events, (list, tuple)):
        raise ValueError("Danh sach event khong hop le")

    if not events:
        raise ValueError("Danh sach event rong")

    lines = []

    # Kiem tra va chuyen doi du lieu
    # truoc khi bat dau ghi file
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

    # Mo file mot lan cho ca lo
    with file_path.open(
        "a",
        encoding="utf-8"
    ) as file:

        file.writelines(lines)

    return str(file_path)


# ==========================================
# SAVE SINGLE EVENT
# ==========================================

def save_event(event):
    """
    Duy tri tuong thich voi Archiver cu.
    """

    return save_events([event])
