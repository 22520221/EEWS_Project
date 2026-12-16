import math

if __package__:
    from .sta_lta import detect_sta_lta
else:
    from sta_lta import detect_sta_lta


# ==========================================
# CONFIGURATION
# ==========================================

AMPLITUDE_THRESHOLD = 0.5


# ==========================================
# VALIDATE AMPLITUDE
# ==========================================

def validate_amplitude(amplitude):

    if (
        isinstance(amplitude, bool)
        or not isinstance(amplitude, (int, float))
        or not math.isfinite(amplitude)
        or amplitude < 0
    ):
        raise ValueError("Amplitude khong hop le")


# ==========================================
# AMPLITUDE THRESHOLD DETECTION
# ==========================================

def detect_amplitude(amplitude):

    return {
        "p_wave_detected": (
            amplitude >= AMPLITUDE_THRESHOLD
        ),
        "detection_method": "amplitude_threshold",
        "threshold": AMPLITUDE_THRESHOLD
    }


# ==========================================
# WAVEFORM DETECTION
# ==========================================

def detect_waveform(message):

    waveform = message.get("waveform")
    sampling_rate = message.get("sampling_rate")

    if not isinstance(waveform, list) or not waveform:
        raise ValueError("Waveform khong hop le")

    if (
        isinstance(sampling_rate, bool)
        or not isinstance(sampling_rate, (int, float))
        or not math.isfinite(sampling_rate)
        or sampling_rate <= 0
    ):
        raise ValueError("Sampling rate khong hop le")

    sample_count = message.get("sample_count")

    if sample_count is not None:
        if sample_count != len(waveform):
            raise ValueError(
                "Sample count khong khop waveform"
            )

    result = detect_sta_lta(
        waveform,
        sampling_rate
    )

    result["sampling_rate"] = sampling_rate

    result["sample_count"] = len(waveform)

    result["window_seconds"] = (
        len(waveform) / sampling_rate
    )

    return result


# ==========================================
# MAIN P-WAVE DETECTION
# ==========================================


def detect_p_wave(message):

    if not isinstance(message, dict):
        raise ValueError("Message khong hop le")

    amplitude = message.get("amplitude")

    validate_amplitude(amplitude)

    if "waveform" in message:

        detection_result = detect_waveform(
            message
        )

    else:

        detection_result = detect_amplitude(
            amplitude
        )

    result = {
        "schema_version": "1.0",
        "event_type": "p_wave.result",

        "event_id": message.get("event_id"),
        "run_id": message.get("run_id"),
        "sequence": message.get("sequence"),

        "station_id": message.get("station_id"),
        "timestamp": message.get("timestamp"),

        "latitude": message.get("latitude"),
        "longitude": message.get("longitude"),

        "amplitude": amplitude
    }

    # Preserve source metadata
    metadata_fields = (
        "data_source",
        "amplitude_unit",
        "ingestion_mode",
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
            result[field] = message[field]

    result.update(detection_result)

    return result
