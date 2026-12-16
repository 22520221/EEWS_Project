import math

from datetime import datetime, timezone


# ==========================================
# CONFIGURATION
# ==========================================

LOW_THRESHOLD = 0.5
MEDIUM_THRESHOLD = 0.7
HIGH_THRESHOLD = 0.9

SUPPORTED_METHODS = (
    "amplitude_threshold",
    "classic_sta_lta"
)


# ==========================================
# VALIDATE NUMBER
# ==========================================

def is_valid_number(value):

    return (
        not isinstance(value, bool)
        and isinstance(value, (int, float))
        and math.isfinite(value)
    )


# ==========================================
# VALIDATE DETECTION RESULT
# ==========================================

def validate_detection_result(message):

    if not isinstance(message, dict):
        raise ValueError("Message khong hop le")

    required_fields = [
        "event_id",
        "station_id",
        "timestamp",
        "amplitude",
        "p_wave_detected"
    ]

    for field in required_fields:

        if field not in message:
            raise ValueError(
                f"Message thieu truong: {field}"
            )

    amplitude = message["amplitude"]
    detected = message["p_wave_detected"]

    if (
        not is_valid_number(amplitude)
        or amplitude < 0
    ):
        raise ValueError("Amplitude khong hop le")

    if not isinstance(detected, bool):
        raise ValueError(
            "p_wave_detected khong hop le"
        )

    # Ho tro message cu khong co detection_method
    method = message.get(
        "detection_method",
        "amplitude_threshold"
    )

    if method not in SUPPORTED_METHODS:
        raise ValueError(
            "Detection method khong duoc ho tro"
        )

    # Kiem tra ket qua cua thuat toan cu
    if method == "amplitude_threshold":

        if detected != (amplitude >= LOW_THRESHOLD):
            raise ValueError(
                "Ket qua amplitude threshold khong nhat quan"
            )

    # Kiem tra ket qua cua STA/LTA
    elif method == "classic_sta_lta":

        ratio = message.get("max_sta_lta_ratio")
        threshold = message.get("threshold")

        if (
            not is_valid_number(ratio)
            or ratio < 0
        ):
            raise ValueError(
                "STA/LTA ratio khong hop le"
            )

        if (
            not is_valid_number(threshold)
            or threshold <= 0
        ):
            raise ValueError(
                "STA/LTA threshold khong hop le"
            )

        if detected != (ratio >= threshold):
            raise ValueError(
                "Ket qua STA/LTA khong nhat quan"
            )

    return amplitude, detected, method


# ==========================================
# CLASSIFY ALERT LEVEL
# ==========================================

def classify_alert_level(amplitude):

    if amplitude >= HIGH_THRESHOLD:
        return "HIGH"

    if amplitude >= MEDIUM_THRESHOLD:
        return "MEDIUM"

    return "LOW"


# ==========================================
# MAIN DECISION SUPPORT SYSTEM
# ==========================================


def make_decision(message):

    amplitude, detected, method = (
        validate_detection_result(message)
    )

    if not detected:
        return None

    # Identify data source
    data_source = str(
        message.get("data_source") or "unknown"
    ).strip().lower() or "unknown"

    amplitude_unit = str(
        message.get("amplitude_unit") or ""
    ).strip().lower()

    if data_source == "simulation":

        is_simulation = True
        verification_status = "SIMULATED"

        if amplitude_unit in (
            "",
            "normalized",
            "normalized_amplitude"
        ):
            alert_level = classify_alert_level(
                amplitude
            )
        else:
            alert_level = "UNVERIFIED"

    elif data_source == "geofon":

        is_simulation = False
        verification_status = "UNVERIFIED"
        alert_level = "UNVERIFIED"

    else:

        is_simulation = None
        verification_status = "UNVERIFIED"
        alert_level = "UNVERIFIED"

    # Create alert for all data sources
    alert = {
        "schema_version": "1.0",
        "event_type": "earthquake.alert",

        "alert_id": (
            f"ALERT-{message['event_id']}"
        ),

        "event_id": message["event_id"],
        "run_id": message.get("run_id"),
        "sequence": message.get("sequence"),

        "station_id": message["station_id"],
        "timestamp": message["timestamp"],

        "latitude": message.get("latitude"),
        "longitude": message.get("longitude"),

        "amplitude": amplitude,
        "p_wave_detected": detected,

        "alert_level": alert_level,

        "detection_method": method,
        "detection_threshold": message.get(
            "threshold",
            LOW_THRESHOLD
        ),

        "decision_method": "rule_based",

        "data_source": data_source,
        "amplitude_unit": message.get("amplitude_unit"),
        "ingestion_mode": message.get("ingestion_mode"),

        "is_simulation": is_simulation,
        "verification_status": verification_status,
        "is_official_warning": False,

        "alert_created_at": datetime.now(
            timezone.utc
        ).isoformat()
    }

    # Preserve STA/LTA detection information
    if method == "classic_sta_lta":

        alert.update({
            "max_sta_lta_ratio": message.get(
                "max_sta_lta_ratio"
            ),

            "sta_seconds": message.get(
                "sta_seconds"
            ),

            "lta_seconds": message.get(
                "lta_seconds"
            ),

            "trigger_index": message.get(
                "trigger_index"
            ),

            "trigger_time_seconds": message.get(
                "trigger_time_seconds"
            ),

            "sampling_rate": message.get(
                "sampling_rate"
            ),

            "sample_count": message.get(
                "sample_count"
            ),

            "window_seconds": message.get(
                "window_seconds"
            )
        })

    # Preserve additional source metadata
    metadata_fields = (
        "signal_type",
        "network",
        "station",
        "location",
        "channel",
        "waveform_start_time",
        "waveform_end_time",
        "source_file",
        "source_event_id",
        "source_run_id"
    )

    for field in metadata_fields:
        if field in message:
            alert[field] = message[field]

    return alert
