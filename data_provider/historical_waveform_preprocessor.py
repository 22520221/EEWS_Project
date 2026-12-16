
import hashlib
import json
import math
from bisect import bisect_left
from collections import Counter, defaultdict
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path

import numpy as np
from obspy import read, read_inventory


PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATASET_ROOT = (
    PROJECT_ROOT / "data_provider/data/real_2026"
)

WAVEFORM_ROOT = DATASET_ROOT / "waveforms"
OUTPUT_DIR = DATASET_ROOT / "processed"

OUTPUT_FILE = OUTPUT_DIR / "real_2026_windows.jsonl"
SUMMARY_FILE = OUTPUT_DIR / "preprocessing_summary.json"

WINDOW_SECONDS = 10
SCHEMA_VERSION = "1.0"
RUN_ID = "REAL2026"

ALLOWED_SAMPLING_RATES = (20.0, 40.0, 50.0)


def utc_now():
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def sha256_file(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


@lru_cache(maxsize=8)
def load_inventory(path):
    return read_inventory(str(path))


def load_receipts():
    receipts = []

    for path in WAVEFORM_ROOT.glob("*/*.json"):
        if path.name.endswith(".no_data.json"):
            continue

        receipt = json.loads(
            path.read_text(encoding="utf-8")
        )

        receipts.append(receipt)

    receipts.sort(
        key=lambda row: (
            row["nslc"],
            row["actual_start"],
            row["request_id"]
        )
    )

    request_ids = [
        row["request_id"] for row in receipts
    ]

    if len(request_ids) != len(set(request_ids)):
        raise ValueError("Duplicate request IDs")

    return receipts


def validate_waveform(receipt, path):
    if not path.is_file():
        raise ValueError("Missing MiniSEED file")

    if sha256_file(path) != receipt["sha256"]:
        raise ValueError("SHA-256 mismatch")

    stream = read(str(path))

    if not stream:
        raise ValueError("Empty waveform")

    if stream.get_gaps():
        raise ValueError("Waveform contains gaps or overlaps")

    stream.merge(method=0)

    if len(stream) != 1:
        raise ValueError("Expected one continuous trace")

    trace = stream[0]

    if trace.id != receipt["nslc"]:
        raise ValueError("NSLC mismatch")

    rate = float(trace.stats.sampling_rate)

    if rate not in ALLOWED_SAMPLING_RATES:
        raise ValueError("Unsupported sampling rate")

    if not math.isclose(
        rate,
        float(receipt["sampling_rate_hz"])
    ):
        raise ValueError("Sampling rate mismatch")

    if trace.stats.npts != receipt["samples"]:
        raise ValueError("Sample count mismatch")

    if np.ma.isMaskedArray(trace.data):
        if np.ma.getmaskarray(trace.data).any():
            raise ValueError("Masked waveform samples")

    if not np.isfinite(trace.data).all():
        raise ValueError("Non-finite waveform samples")

    if not np.issubdtype(
        trace.data.dtype,
        np.integer
    ):
        raise ValueError("Expected integer raw counts")

    return trace


def get_coordinates(receipt, trace):
    metadata_path = (
        PROJECT_ROOT / receipt["metadata_file"]
    )

    inventory = load_inventory(str(metadata_path))

    coordinates = inventory.get_coordinates(
        trace.id,
        trace.stats.starttime
    )

    latitude = float(coordinates["latitude"])
    longitude = float(coordinates["longitude"])

    if not (
        math.isfinite(latitude)
        and math.isfinite(longitude)
        and -90 <= latitude <= 90
        and -180 <= longitude <= 180
    ):
        raise ValueError("Invalid station coordinates")

    return latitude, longitude


def reserve_interval(intervals, start, end):
    """
    Reject overlapping intervals on the same NSLC.

    Intervals use half-open boundaries: [start, end).
    """

    index = bisect_left(intervals, (start, end))

    if index > 0:
        previous_end = intervals[index - 1][1]

        if previous_end > start:
            return False

    if index < len(intervals):
        next_start = intervals[index][0]

        if next_start < end:
            return False

    intervals.insert(index, (start, end))

    return True


def make_window_id(nslc, start, rate):
    value = (
        f"{nslc}|{start.ns}|"
        f"{rate}|{WINDOW_SECONDS}"
    )

    return hashlib.sha256(
        value.encode("utf-8")
    ).hexdigest()[:24]


def main():
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    receipts = load_receipts()

    if not receipts:
        raise ValueError("No waveform receipts found")

    print("=" * 60)
    print("REAL-2026 WAVEFORM PREPROCESSING")
    print("=" * 60)
    print("Input waveforms:", len(receipts))

    counters = Counter()
    providers = Counter()
    sampling_rates = Counter()
    rejection_reasons = Counter()

    accepted_intervals = defaultdict(list)

    accepted_events = set()
    accepted_stations = set()
    accepted_channels = set()

    sequence = 0
    generated_at = utc_now()

    temp_output = OUTPUT_FILE.with_suffix(".jsonl.tmp")

    with temp_output.open(
        "w", encoding="utf-8"
    ) as output:

        for index, receipt in enumerate(receipts, 1):

            request_id = receipt["request_id"]
            earthquake_id = receipt["event_id"]

            path = (
                WAVEFORM_ROOT
                / earthquake_id
                / f"{request_id}.mseed"
            )

            counters["input_samples"] += receipt["samples"]

            try:
                trace = validate_waveform(
                    receipt, path
                )

                latitude, longitude = get_coordinates(
                    receipt, trace
                )

            except Exception as error:
                counters["rejected_waveforms"] += 1
                rejection_reasons[str(error)] += 1

                print(
                    f"[{index}/{len(receipts)}] "
                    f"REJECTED {request_id}: {error}"
                )

                continue

            counters["valid_waveforms"] += 1
            counters["valid_samples"] += trace.stats.npts

            rate = float(trace.stats.sampling_rate)

            window_samples = int(
                rate * WINDOW_SECONDS
            )

            total_windows = (
                trace.stats.npts // window_samples
            )

            remainder = (
                trace.stats.npts % window_samples
            )

            counters["discarded_tail_samples"] += remainder

            network = trace.stats.network
            station = trace.stats.station
            location = trace.stats.location
            channel = trace.stats.channel

            nslc = trace.id
            station_id = f"{network}.{station}"

            emitted = 0

            for window_index in range(total_windows):

                counters["candidate_windows"] += 1

                first = window_index * window_samples
                last = first + window_samples

                start = (
                    trace.stats.starttime + first / rate
                )

                end_exclusive = (
                    start + WINDOW_SECONDS
                )

                end_inclusive = (
                    start + (window_samples - 1) / rate
                )

                if not reserve_interval(
                    accepted_intervals[nslc],
                    start.ns,
                    end_exclusive.ns
                ):
                    counters["overlapping_windows"] += 1
                    counters["overlapping_samples"] += (
                        window_samples
                    )
                    continue

                samples = trace.data[first:last]

                amplitude = float(
                    np.max(
                        np.abs(
                            samples.astype(np.float64)
                        )
                    )
                )

                sequence += 1

                window_id = make_window_id(
                    nslc, start, rate
                )

                message = {
                    "schema_version": SCHEMA_VERSION,
                    "event_type": "seismic.raw",
                    "event_id": (
                        f"{RUN_ID}-{sequence:08d}"
                    ),
                    "run_id": RUN_ID,
                    "sequence": sequence,
                    "timestamp": generated_at,

                    "station_id": station_id,
                    "network": network,
                    "station": station,
                    "location": location,
                    "channel": channel,

                    "latitude": latitude,
                    "longitude": longitude,
                    "sampling_rate": rate,

                    "data_source": receipt["provider"],
                    "signal_type": "unknown",

                    "waveform_start_time": str(start),
                    "waveform_end_time": str(end_inclusive),
                    "window_seconds": float(WINDOW_SECONDS),

                    "sample_count": window_samples,
                    "waveform": samples.tolist(),

                    "amplitude": amplitude,
                    "amplitude_unit": "counts",

                    "source_file": path.name,

                    "dataset_name": "REAL-2026",
                    "source_mode": "historical",
                    "earthquake_id": earthquake_id,
                    "source_request_id": request_id,
                    "window_id": window_id,
                    "nslc": nslc,

                    "source_sha256": receipt["sha256"],
                    "metadata_file": receipt["metadata_file"],
                    "ground_truth": None
                }

                output.write(
                    json.dumps(
                        message,
                        ensure_ascii=False,
                        allow_nan=False,
                        separators=(",", ":")
                    ) + "\n"
                )

                emitted += 1

                counters["output_windows"] += 1
                counters["output_samples"] += window_samples

                providers[receipt["provider"]] += 1
                sampling_rates[str(rate)] += 1

                accepted_events.add(earthquake_id)
                accepted_stations.add(station_id)
                accepted_channels.add(nslc)

            print(
                f"[{index}/{len(receipts)}] "
                f"{nslc} | Windows: {emitted}/{total_windows}"
            )

    assert (
        counters["valid_waveforms"]
        + counters["rejected_waveforms"]
        == len(receipts)
    )

    assert (
        counters["candidate_windows"]
        == counters["output_windows"]
        + counters["overlapping_windows"]
    )

    assert (
        counters["valid_samples"]
        == counters["output_samples"]
        + counters["overlapping_samples"]
        + counters["discarded_tail_samples"]
    )

    if counters["output_windows"] == 0:
        temp_output.unlink(missing_ok=True)
        raise ValueError("No valid output windows")

    temp_output.replace(OUTPUT_FILE)

    summary = {
        "dataset_name": "REAL-2026",
        "generated_at": generated_at,
        "input_waveforms": len(receipts),

        "input_samples": counters["input_samples"],
        "valid_waveforms": counters["valid_waveforms"],
        "rejected_waveforms": counters["rejected_waveforms"],
        "valid_samples": counters["valid_samples"],

        "candidate_windows": counters["candidate_windows"],
        "overlapping_windows": counters["overlapping_windows"],
        "overlapping_samples": counters["overlapping_samples"],
        "discarded_tail_samples": (
            counters["discarded_tail_samples"]
        ),

        "output_windows": counters["output_windows"],
        "output_samples": counters["output_samples"],

        "earthquake_events": len(accepted_events),
        "unique_stations": len(accepted_stations),
        "unique_channels": len(accepted_channels),

        "window_seconds": WINDOW_SECONDS,

        "cumulative_duration_hours": round(
            counters["output_windows"]
            * WINDOW_SECONDS / 3600,
            4
        ),

        "windows_by_provider": dict(providers),
        "windows_by_sampling_rate": dict(sampling_rates),
        "rejection_reasons": dict(rejection_reasons),

        "output_file": OUTPUT_FILE.relative_to(
            PROJECT_ROOT
        ).as_posix(),

        "output_size_mib": round(
            OUTPUT_FILE.stat().st_size / 1024**2,
            4
        ),

        "output_sha256": sha256_file(OUTPUT_FILE),

        "accounting": "PASS",

        "status": (
            "PASS"
            if counters["rejected_waveforms"] == 0
            else "PARTIAL"
        )
    }

    SUMMARY_FILE.write_text(
        json.dumps(summary, indent=2),
        encoding="utf-8"
    )

    print()
    print("=" * 60)
    print("PREPROCESSING SUMMARY")
    print("=" * 60)

    print(json.dumps(summary, indent=2))

    print("Output:", OUTPUT_FILE)
    print("Summary:", SUMMARY_FILE)
    print("Preprocessing:", summary["status"])


if __name__ == "__main__":
    main()
