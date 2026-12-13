
import numpy as np


# ==========================================
# SIGNAL GENERATOR CONFIGURATION
# ==========================================

SAMPLING_RATE = 100
WINDOW_SECONDS = 10

NOISE_STD = 0.02

P_WAVE_FREQUENCY = 5.0
P_WAVE_ONSET_SECONDS = 6.0
P_WAVE_DECAY = 0.8


# ==========================================
# GENERATE SEISMIC WAVEFORM
# ==========================================

def generate_waveform(
    signal_type="noise",
    sampling_rate=SAMPLING_RATE,
    window_seconds=WINDOW_SECONDS,
    peak_amplitude=0.8,
    seed=None
):
    """
    Tao cua so tin hieu dia chan mo phong.

    signal_type:
        noise  - Chi co nhieu nen
        p_wave - Co tin hieu song P mo phong

    seed:
        Ho tro tai lap du lieu kiem thu.
    """

    if signal_type not in ("noise", "p_wave"):
        raise ValueError("Signal type khong hop le")

    if sampling_rate <= 0 or window_seconds <= 0:
        raise ValueError("Thong so lay mau khong hop le")

    if not np.isfinite(peak_amplitude) or peak_amplitude <= 0:
        raise ValueError("Peak amplitude khong hop le")

    if signal_type == "p_wave":
        if window_seconds <= P_WAVE_ONSET_SECONDS:
            raise ValueError("Cua so tin hieu qua ngan")

        if sampling_rate <= 2 * P_WAVE_FREQUENCY:
            raise ValueError("Tan so lay mau qua thap")

    rng = np.random.default_rng(seed)

    sample_count = int(sampling_rate * window_seconds)

    if sample_count <= 0:
        raise ValueError("So mau khong hop le")

    time_axis = np.arange(sample_count) / sampling_rate

    # Tao nhieu nen Gaussian
    waveform = rng.normal(
        loc=0.0,
        scale=NOISE_STD,
        size=sample_count
    )

    # Bo sung tin hieu song P mo phong
    if signal_type == "p_wave":

        onset_index = int(
            P_WAVE_ONSET_SECONDS * sampling_rate
        )

        relative_time = (
            time_axis[onset_index:]
            - P_WAVE_ONSET_SECONDS
        )

        envelope = np.exp(
            -P_WAVE_DECAY * relative_time
        )

        p_wave = (
            envelope
            * np.sin(
                2 * np.pi
                * P_WAVE_FREQUENCY
                * relative_time
            )
        )

        current_peak = np.max(np.abs(p_wave))

        if current_peak > 0:
            p_wave = (
                p_wave / current_peak
                * peak_amplitude
            )

        waveform[onset_index:] += p_wave

    # Lam tron de giam kich thuoc JSON
    waveform = np.round(waveform, 6)

    amplitude = float(
        np.max(np.abs(waveform))
    )

    return {
        "sampling_rate": sampling_rate,
        "window_seconds": window_seconds,
        "sample_count": sample_count,
        "waveform": waveform.tolist(),
        "amplitude": amplitude,
        "signal_type": signal_type
    }
