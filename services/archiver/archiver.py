import math

from datetime import datetime, timezone
from pathlib import Path


# ==========================================
# VALIDATE WAVEFORM
# ==========================================

def validate_waveform(message):

    waveform = message.get("waveform")

    if not isinstance(waveform, list) or not waveform:
        raise ValueError("Waveform khong hop le")

    for sample in waveform:

        if (
            isinstance(sample, bool)
            or not isinstance(sample, (int, float))
            or not math.isfinite(sample)
        ):
            raise ValueError("Mau tin hieu khong hop le")

    sampling_rate = message.get("sampling_rate")

    if (
        isinstance(sampling_rate, bool)
        or not isinstance(sampling_rate, (int, float))
        or not math.isfinite(sampling_rate)
        or sampling_rate <= 0
    ):
        raise ValueError("Sampling rate khong hop le")

    sample_count = message.get(
        "sample_count",
        len(waveform)
    )

    if sample_count != len(waveform):
        raise ValueError(
            "Sample count khong khop waveform"
        )

    return waveform


# ==========================================
# PREPARE ARCHIVE EVENT
# ==========================================

def archive_event(message):

    if not isinstance(message, dict):
        raise ValueError("Message khong hop le")

    required_fields = [
        "event_id",
        "station_id",
        "timestamp",
        "amplitude"
    ]

    for field in required_fields:

        if field not in message:
            raise ValueError(
                f"Message thieu truong: {field}"
            )

    amplitude = message["amplitude"]

    if (
        isinstance(amplitude, bool)
        or not isinstance(amplitude, (int, float))
        or not math.isfinite(amplitude)
        or amplitude < 0
    ):
        raise ValueError("Amplitude khong hop le")

    event = {
        "schema_version": "1.0",
        "event_type": "archive.event",

        "event_id": message["event_id"],
        "run_id": message.get("run_id"),
        "sequence": message.get("sequence"),

        "station_id": message["station_id"],
        "timestamp": message["timestamp"],

        "latitude": message.get("latitude"),
        "longitude": message.get("longitude"),

        "amplitude": amplitude,

        "sampling_rate": message.get(
            "sampling_rate"
        ),

        "channel": message.get("channel"),

        "data_source": message.get(
            "data_source"
        ),

        "archived_at": datetime.now(
            timezone.utc
        ).isoformat()
    }

    # Luu waveform neu message co du lieu tin hieu
    if "waveform" in message:

        waveform = validate_waveform(message)

        event.update({
            "waveform": waveform,

            "sample_count": len(waveform),

            "window_seconds": (
                len(waveform)
                / message["sampling_rate"]
            ),

            "signal_type": message.get(
                "signal_type"
            )
        })

    return event


# ==========================================
# CREATE STORAGE CONFIRMATION
# ==========================================

def create_archive_confirmation(
    event,
    storage_path
):

    confirmation = {
        key: value
        for key, value in event.items()
        if key != "waveform"
    }

    confirmation["waveform_stored"] = (
        "waveform" in event
    )

    confirmation["storage_file"] = (
        Path(storage_path).name
    )

    confirmation["storage_status"] = "SAVED"

    confirmation["storage_completed_at"] = (
        datetime.now(timezone.utc).isoformat()
    )

    return confirmation
