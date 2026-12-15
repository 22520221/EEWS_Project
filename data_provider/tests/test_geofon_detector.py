import json
import math
import sys
import time

from pathlib import Path

import numpy as np
from obspy import read


# ==========================================
# PROJECT CONFIGURATION
# ==========================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(PROJECT_ROOT))

from services.p_wave_detector.detector import detect_p_wave


DATA_DIR = (
    PROJECT_ROOT
    / "data_provider"
    / "data"
    / "geofon"
)

JSONL_FILE = (
    DATA_DIR
    / "GE_MORC_BHZ_20261215_121148.jsonl"
)

MSEED_FILE = (
    DATA_DIR
    / "GE_MORC_BHZ_20261215_121148.mseed"
)

EXPECTED_MESSAGES = 33
EXPECTED_SAMPLES = 6600


# ==========================================
# LOAD ORIGINAL DATA
# ==========================================

stream = read(str(MSEED_FILE))

original_waveform = stream[0].data

messages = []

with open(JSONL_FILE, "r", encoding="utf-8") as file:

    for line in file:

        if line.strip():
            messages.append(json.loads(line))


# ==========================================
# TEST DETECTOR
# ==========================================

success_count = 0
failed_count = 0

triggered_count = 0
not_triggered_count = 0

total_samples = 0

processing_times = []
sta_lta_ratios = []

event_ids = set()

print("Testing GEOFON data with P-wave Detector...")
print("Total messages:", len(messages))

print("\n--- DETECTION RESULTS ---")

for index, message in enumerate(messages):

    try:

        waveform = message["waveform"]
        sampling_rate = message["sampling_rate"]

        # Validate message structure
        assert message["schema_version"] == "1.0"
        assert message["event_type"] == "seismic.raw"
        assert message["data_source"] == "geofon"
        assert message["signal_type"] == "unknown"

        assert message["station_id"] == "GE.MORC"
        assert message["channel"] == "BHZ"

        assert sampling_rate == 20.0
        assert message["window_seconds"] == 10.0

        assert message["sample_count"] == 200
        assert len(waveform) == 200

        assert message["sequence"] == index + 1
        assert message["event_id"] not in event_ids

        event_ids.add(message["event_id"])

        # Validate amplitude
        expected_amplitude = max(
            abs(value) for value in waveform
        )

        assert message["amplitude"] == expected_amplitude

        # Compare with original MiniSEED
        start_index = index * 200
        end_index = start_index + 200

        original_samples = original_waveform[
            start_index:end_index
        ]

        assert np.array_equal(
            waveform,
            original_samples
        ), "Waveform mismatch"

        # Measure detector processing time
        start_time = time.perf_counter()

        result = detect_p_wave(message)

        elapsed_ms = (
            time.perf_counter() - start_time
        ) * 1000

        # Validate detection result
        assert result["detection_method"] == "classic_sta_lta"

        assert isinstance(
            result["p_wave_detected"],
            bool
        )

        ratio = result["max_sta_lta_ratio"]

        assert math.isfinite(ratio)
        assert ratio >= 0

        processing_times.append(elapsed_ms)
        sta_lta_ratios.append(ratio)

        total_samples += len(waveform)

        if result["p_wave_detected"]:
            triggered_count += 1
        else:
            not_triggered_count += 1

        success_count += 1

        print(
            f"Message {message['sequence']:02d} | "
            f"Triggered: {result['p_wave_detected']} | "
            f"STA/LTA: {ratio:.4f} | "
            f"Time: {elapsed_ms:.4f} ms"
        )

    except Exception as error:

        failed_count += 1

        print(
            f"Message {index + 1:02d} | "
            f"FAIL: {error!r}"
        )


# ==========================================
# SUMMARY
# ==========================================

print("\n--- TEST SUMMARY ---")

print("Total messages:", len(messages))
print("Successful messages:", success_count)
print("Failed messages:", failed_count)

print("Triggered windows:", triggered_count)
print("Not triggered windows:", not_triggered_count)

print("Total verified samples:", total_samples)

if processing_times:

    print(
        "Average processing time:",
        round(np.mean(processing_times), 4),
        "ms"
    )

    print(
        "Maximum processing time:",
        round(max(processing_times), 4),
        "ms"
    )

    print(
        "P95 processing time:",
        round(np.percentile(processing_times, 95), 4),
        "ms"
    )

if sta_lta_ratios:

    print(
        "Minimum STA/LTA ratio:",
        round(min(sta_lta_ratios), 4)
    )

    print(
        "Maximum STA/LTA ratio:",
        round(max(sta_lta_ratios), 4)
    )

    print(
        "Average STA/LTA ratio:",
        round(np.mean(sta_lta_ratios), 4)
    )


passed = (
    len(messages) == EXPECTED_MESSAGES
    and success_count == EXPECTED_MESSAGES
    and failed_count == 0
    and total_samples == EXPECTED_SAMPLES
    and triggered_count + not_triggered_count
        == EXPECTED_MESSAGES
)

if passed:
    print("\nFINAL RESULT: PASS")
else:
    print("\nFINAL RESULT: FAIL")

sys.exit(0 if passed else 1)
