
import sys
import csv
import time

from pathlib import Path
from statistics import mean

import numpy as np


# ==========================================
# PROJECT CONFIGURATION
# ==========================================

BASE_DIR = Path(__file__).resolve().parent.parent

sys.path.insert(0, str(BASE_DIR))

from data_provider.signal_generator import generate_waveform
from services.p_wave_detector.sta_lta import detect_sta_lta


RESULTS_DIR = (
    BASE_DIR
    / "experiments"
    / "scaling_results"
)

RESULTS_DIR.mkdir(
    parents=True,
    exist_ok=True
)

RESULT_FILE = (
    RESULTS_DIR
    / "sta_lta_sequential_benchmark.csv"
)


# ==========================================
# BENCHMARK CONFIGURATION
# ==========================================

SAMPLING_RATE = 100

MESSAGES_PER_RUN = 1000
REPEAT_COUNT = 3

WARMUP_COUNT = 50

WINDOW_SIZES = [
    1000,
    5000,
    10000,
    20000
]


# ==========================================
# PREPARE INPUT DATA
# ==========================================

def prepare_signals(sample_count):

    signals = []

    window_seconds = (
        sample_count / SAMPLING_RATE
    )

    for index in range(MESSAGES_PER_RUN):

        signal_type = (
            "noise"
            if index % 2 == 0
            else "p_wave"
        )

        signal = generate_waveform(
            signal_type=signal_type,
            sampling_rate=SAMPLING_RATE,
            window_seconds=window_seconds,
            peak_amplitude=0.8,
            seed=index
        )

        signals.append(
            signal["waveform"]
        )

    return signals


# ==========================================
# SEQUENTIAL BENCHMARK
# ==========================================

def benchmark_sequential(
    signals,
    sample_count,
    run_number
):

    # Warm-up
    for waveform in signals[:WARMUP_COUNT]:

        detect_sta_lta(
            waveform,
            SAMPLING_RATE
        )

    latencies = []
    detected_count = 0

    total_start = time.perf_counter()

    for waveform in signals:

        start = time.perf_counter_ns()

        result = detect_sta_lta(
            waveform,
            SAMPLING_RATE
        )

        elapsed_ms = (
            time.perf_counter_ns() - start
        ) / 1_000_000

        latencies.append(elapsed_ms)

        if result["p_wave_detected"]:
            detected_count += 1

    total_elapsed = (
        time.perf_counter() - total_start
    )

    throughput = (
        len(signals) / total_elapsed
    )

    return {
        "sample_count": sample_count,
        "window_seconds": (
            sample_count / SAMPLING_RATE
        ),
        "run_number": run_number,
        "worker_count": 1,
        "message_count": len(signals),
        "detected_count": detected_count,
        "total_seconds": total_elapsed,
        "throughput_msg_s": throughput,
        "avg_latency_ms": mean(latencies),
        "p95_latency_ms": float(
            np.percentile(latencies, 95)
        ),
        "p99_latency_ms": float(
            np.percentile(latencies, 99)
        ),
        "max_latency_ms": max(latencies)
    }


# ==========================================
# PRINT RESULT
# ==========================================

def print_result(result):

    print(
        f"\nRun: {result['run_number']}"
    )

    print(
        "Messages:",
        result["message_count"]
    )

    print(
        "Detected:",
        result["detected_count"]
    )

    print(
        f"Total time: "
        f"{result['total_seconds']:.6f} s"
    )

    print(
        f"Throughput: "
        f"{result['throughput_msg_s']:.2f} msg/s"
    )

    print(
        f"Average latency: "
        f"{result['avg_latency_ms']:.6f} ms"
    )

    print(
        f"P95 latency: "
        f"{result['p95_latency_ms']:.6f} ms"
    )

    print(
        f"P99 latency: "
        f"{result['p99_latency_ms']:.6f} ms"
    )

    print(
        f"Max latency: "
        f"{result['max_latency_ms']:.6f} ms"
    )


# ==========================================
# PRINT SUMMARY
# ==========================================

def print_summary(results):

    print("\n==================================")
    print("SEQUENTIAL BENCHMARK SUMMARY")
    print("==================================")

    for sample_count in WINDOW_SIZES:

        group = [
            row for row in results
            if row["sample_count"] == sample_count
        ]

        avg_throughput = mean(
            row["throughput_msg_s"]
            for row in group
        )

        avg_latency = mean(
            row["avg_latency_ms"]
            for row in group
        )

        avg_p95 = mean(
            row["p95_latency_ms"]
            for row in group
        )

        print(
            f"\nSample count: {sample_count}"
        )

        print(
            f"Mean throughput: "
            f"{avg_throughput:.2f} msg/s"
        )

        print(
            f"Mean latency: "
            f"{avg_latency:.6f} ms"
        )

        print(
            f"Mean P95 latency: "
            f"{avg_p95:.6f} ms"
        )

        print(
            f"Throughput / W3 input rate: "
            f"{avg_throughput / 300:.2f}x"
        )


# ==========================================
# SAVE RESULTS
# ==========================================

def save_results(results):

    with RESULT_FILE.open(
        "w",
        newline="",
        encoding="utf-8-sig"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(results[0].keys())
        )

        writer.writeheader()
        writer.writerows(results)

    print("\nSaved results:", RESULT_FILE)


# ==========================================
# MAIN
# ==========================================

def main():

    all_results = []

    for sample_count in WINDOW_SIZES:

        print("\n==================================")

        print(
            f"SAMPLE COUNT: {sample_count}"
        )

        print("==================================")

        print("Preparing input signals...")

        signals = prepare_signals(
            sample_count
        )

        print(
            "Prepared signals:",
            len(signals)
        )

        for run_number in range(
            1,
            REPEAT_COUNT + 1
        ):

            result = benchmark_sequential(
                signals,
                sample_count,
                run_number
            )

            print_result(result)

            all_results.append(result)

        # Giai phong du lieu truoc kich ban tiep theo
        del signals

    print_summary(all_results)

    save_results(all_results)


if __name__ == "__main__":
    main()
