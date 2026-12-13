
import numpy as np


# ==========================================
# STA/LTA CONFIGURATION
# ==========================================

STA_SECONDS = 0.5
LTA_SECONDS = 5.0
TRIGGER_THRESHOLD = 3.5

EPSILON = 1e-12


# ==========================================
# CALCULATE CLASSIC STA/LTA
# ==========================================

def calculate_sta_lta(
    waveform,
    sampling_rate,
    sta_seconds=STA_SECONDS,
    lta_seconds=LTA_SECONDS
):
    """
    Tinh ty le Classic STA/LTA
    dua tren nang luong tin hieu.
    """

    samples = np.asarray(
        waveform,
        dtype=np.float64
    )

    if samples.ndim != 1 or samples.size == 0:
        raise ValueError("Waveform khong hop le")

    if not np.all(np.isfinite(samples)):
        raise ValueError("Waveform chua gia tri khong hop le")

    if not np.isfinite(sampling_rate) or sampling_rate <= 0:
        raise ValueError("Sampling rate khong hop le")

    if not 0 < sta_seconds < lta_seconds:
        raise ValueError("Cua so STA/LTA khong hop le")

    sta_samples = int(
        sta_seconds * sampling_rate
    )

    lta_samples = int(
        lta_seconds * sampling_rate
    )

    if sta_samples <= 0 or lta_samples <= sta_samples:
        raise ValueError("So mau STA/LTA khong hop le")

    if samples.size < lta_samples:
        raise ValueError("Waveform ngan hon cua so LTA")

    # Tinh nang luong tin hieu
    energy = np.square(samples)

    # Tong tich luy de tinh moving average
    cumulative = np.concatenate(
        ([0.0], np.cumsum(energy))
    )

    sta = (
        cumulative[sta_samples:]
        - cumulative[:-sta_samples]
    ) / sta_samples

    lta = (
        cumulative[lta_samples:]
        - cumulative[:-lta_samples]
    ) / lta_samples

    # Can chinh STA va LTA theo cung thoi diem
    sta_aligned = sta[
        lta_samples - sta_samples:
    ]

    # Khoi tao ty le STA/LTA
    ratio = np.zeros(
        samples.size,
        dtype=np.float64
    )

    ratio[lta_samples - 1:] = (
        sta_aligned
        / np.maximum(lta, EPSILON)
    )

    return ratio


# ==========================================
# DETECT SEISMIC SIGNAL
# ==========================================

def detect_sta_lta(
    waveform,
    sampling_rate,
    threshold=TRIGGER_THRESHOLD
):
    """
    Phat hien su kien dia chan mo phong
    dua tren nguong STA/LTA.
    """

    if not np.isfinite(threshold) or threshold <= 0:
        raise ValueError("Threshold khong hop le")

    ratio = calculate_sta_lta(
        waveform,
        sampling_rate
    )

    max_ratio = float(
        np.max(ratio)
    )

    trigger_indices = np.flatnonzero(
        ratio >= threshold
    )

    detected = trigger_indices.size > 0

    trigger_index = None
    trigger_time_seconds = None

    if detected:

        trigger_index = int(
            trigger_indices[0]
        )

        trigger_time_seconds = (
            trigger_index / sampling_rate
        )

    return {
        "p_wave_detected": bool(detected),
        "detection_method": "classic_sta_lta",
        "threshold": float(threshold),
        "sta_seconds": STA_SECONDS,
        "lta_seconds": LTA_SECONDS,
        "max_sta_lta_ratio": max_ratio,
        "trigger_index": trigger_index,
        "trigger_time_seconds": trigger_time_seconds
    }
