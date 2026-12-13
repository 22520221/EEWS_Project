
import csv
import os
import sys
import time
import multiprocessing as mp

from pathlib import Path
from collections import Counter
from statistics import mean


# ==========================================
# PROJECT PATH
# ==========================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(PROJECT_ROOT))

from data_provider.signal_generator import generate_waveform

from services.p_wave_detector.detector import detect_p_wave

from services.p_wave_detector.parallel_processor import (
    ParallelProcessor
)


# ==========================================
# CONFIGURATION
# ==========================================

TOTAL_MESSAGES = 1000

WAVEFORM_MESSAGES = 800

BATCH_SIZE = 32

REPETITIONS = 3

WORKER_CONFIGS = [2, 4]

RESULTS_DIR = (
    PROJECT_ROOT
    / "experiments"
    / "scaling_results"
)

RESULT_FILE = (
    RESULTS_DIR
    / "multiprocessing_validation.csv"
)


# ==========================================
# GENERATE TEST MESSAGES
# ==========================================

def generate_test_messages():

    messages = []

    for sequence in range(1, TOTAL_MESSAGES + 1):

        expected = sequence % 2 == 1

        message = {
            "schema_version": "1.0",
            "event_type": "seismic.raw",

            "event_id": f"MPTEST-{sequence:06d}",
            "run_id": "MPTEST",
            "sequence": sequence,

            "station_id": "STA001",
            "timestamp": "2026-12-12T00:00:00Z",

            "latitude": 10.772,
            "longitude": 106.698,

            "sampling_rate": 100
        }

        if sequence <= WAVEFORM_MESSAGES:

            signal = generate_waveform(
                signal_type=(
                    "p_wave" if expected else "noise"
                ),
                sampling_rate=100,
                window_seconds=10,
                peak_amplitude=0.8,
                seed=42 + sequence
            )

            message.update(signal)

        else:

            message["amplitude"] = (
                0.8 if expected else 0.2
            )

        messages.append(message)

    return messages


# ==========================================
# PROCESS BATCHES
# ==========================================

def process_messages(processor, messages):

    results = []

    for start in range(
        0,
        len(messages),
        BATCH_SIZE
    ):

        batch = messages[
            start:start + BATCH_SIZE
        ]

        batch_results = processor.process_batch(
            batch
        )

        results.extend(batch_results)

    return results


# ==========================================
# VERIFY RESULTS
# ==========================================

def verify_results(
    messages,
    results,
    reference=None
):

    expected_ids = [
        m["event_id"]
        for m in messages
    ]

    actual_ids = [
        r["event_id"]
        for r in results
    ]

    unique_ids = set(actual_ids)

    duplicates = (
        len(actual_ids) - len(unique_ids)
    )

    missing = len(
        set(expected_ids) - unique_ids
    )

    unexpected = len(
        unique_ids - set(expected_ids)
    )

    correct_order = (
        expected_ids == actual_ids
    )

    correct_decisions = sum(
        r["p_wave_detected"]
        == (r["sequence"] % 2 == 1)
        for r in results
    )

    detected = sum(
        r["p_wave_detected"]
        for r in results
    )

    waveform_count = sum(
        r["detection_method"] == "classic_sta_lta"
        for r in results
    )

    amplitude_count = sum(
        r["detection_method"] == "amplitude_threshold"
        for r in results
    )

    identical = (
        results == reference
        if reference is not None
        else True
    )

    print("Total results:", len(results))
    print("Unique IDs:", len(unique_ids))
    print("Duplicates:", duplicates)
    print("Missing IDs:", missing)
    print("Unexpected IDs:", unexpected)

    print("Correct order:", correct_order)

    print("P-wave detected:", detected)
    print("Noise detected:", len(results) - detected)

    print("Correct decisions:", correct_decisions)

    print("Waveform results:", waveform_count)
    print("Amplitude results:", amplitude_count)

    print("Identical to reference:", identical)

    assert len(results) == len(messages)

    assert duplicates == 0
    assert missing == 0
    assert unexpected == 0

    assert correct_order
    assert correct_decisions == len(messages)

    assert waveform_count == WAVEFORM_MESSAGES

    assert amplitude_count == (
        TOTAL_MESSAGES - WAVEFORM_MESSAGES
    )

    assert identical

    print("Validation: PASS")


# ==========================================
# WORKER PID PROBE
# ==========================================

def detect_with_pid(message):

    result = detect_p_wave(message)

    return os.getpid(), result


def verify_worker_processes(
    processor,
    messages
):

    print("\n--- WORKER PID CHECK ---")

    parent_pid = os.getpid()

    worker_results = list(
        processor.executor.map(
            detect_with_pid,
            messages,
            chunksize=1
        )
    )

    counts = Counter(
        pid for pid, result in worker_results
    )

    print("Main PID:", parent_pid)
    print("Configured workers:", processor.workers)
    print("Active worker PIDs:", len(counts))

    for pid, count in sorted(counts.items()):

        print(
            f"Worker PID {pid}: "
            f"{count} messages"
        )

    assert parent_pid not in counts

    assert len(counts) <= processor.workers

    assert sum(counts.values()) == len(messages)

    assert [
        result for pid, result in worker_results
    ] == [
        detect_p_wave(message)
        for message in messages
    ]

    if len(counts) >= 2:

        print("Multiple worker processes: PASS")

    else:

        print(
            "Multiple worker processes: "
            "NOT CONFIRMED"
        )

    return set(counts)


# ==========================================
# EXCEPTION PROPAGATION
# ==========================================

def verify_exception(processor):

    print("\n--- EXCEPTION CHECK ---")

    invalid_message = {
        "event_id": "MPTEST-INVALID",
        "amplitude": -1.0
    }

    try:

        processor.process_batch(
            [invalid_message]
        )

    except ValueError as error:

        print("Expected exception:", error)
        print("Exception propagation: PASS")

    else:

        raise AssertionError(
            "Invalid message was not rejected"
        )


# ==========================================
# PROCESSOR CLOSE CHECK
# ==========================================

def verify_closed(processor):

    assert processor.closed

    assert processor.executor is None

    try:

        processor.process_batch([])

    except RuntimeError as error:

        print("Expected exception:", error)
        print("Processor close: PASS")

    else:

        raise AssertionError(
            "Closed processor accepted a batch"
        )


# ==========================================
# BENCHMARK CONFIGURATION
# ==========================================

def benchmark(
    mode,
    workers,
    messages,
    reference
):

    print("\n" + "=" * 60)

    print("Mode:", mode)
    print("Workers:", workers)
    print("Batch size:", BATCH_SIZE)

    print("=" * 60)

    rows = []

    startup_start = time.perf_counter()

    with ParallelProcessor(
        mode=mode,
        workers=max(1, workers),
        start_method="spawn"
    ) as processor:

        # Khoi tao va warm-up Process Pool
        warmup_results = processor.process_batch(
            messages[:BATCH_SIZE]
        )

        assert warmup_results == reference[:BATCH_SIZE]

        startup_seconds = (
            time.perf_counter() - startup_start
        )

        print(
            "Startup + warm-up:",
            round(startup_seconds, 6),
            "seconds"
        )

        print(
            "Empty batch:",
            processor.process_batch([])
        )

        assert processor.process_batch([]) == []

        first_pids = set()
        second_pids = set()

        if mode == "multiprocessing":

            first_pids = verify_worker_processes(
                processor,
                messages
            )

        durations = []

        # Do thoi gian xu ly sau warm-up
        for repetition in range(
            1,
            REPETITIONS + 1
        ):

            start = time.perf_counter()

            results = process_messages(
                processor,
                messages
            )

            elapsed = (
                time.perf_counter() - start
            )

            throughput = (
                len(messages) / elapsed
            )

            durations.append(elapsed)

            print(
                f"\nRepetition {repetition}:"
            )

            print(
                "Duration:",
                round(elapsed, 6),
                "seconds"
            )

            print(
                "Throughput:",
                round(throughput, 2),
                "msg/s"
            )

            verify_results(
                messages,
                results,
                reference
            )

            rows.append({
                "mode": mode,
                "workers": workers,
                "batch_size": BATCH_SIZE,
                "repetition": repetition,
                "total_messages": len(messages),
                "waveform_messages": WAVEFORM_MESSAGES,
                "amplitude_messages": (
                    TOTAL_MESSAGES
                    - WAVEFORM_MESSAGES
                ),
                "startup_warmup_seconds": round(
                    startup_seconds, 6
                ),
                "duration_seconds": round(
                    elapsed, 6
                ),
                "throughput_msg_s": round(
                    throughput, 2
                ),
                "identical_results": True
            })

        if mode == "multiprocessing":

            second_pids = verify_worker_processes(
                processor,
                messages
            )

            print(
                "Worker PIDs reused:",
                sorted(first_pids & second_pids)
            )

            print(
                "Same observed PID set:",
                first_pids == second_pids
            )

            assert first_pids & second_pids

            assert len(
                first_pids | second_pids
            ) <= workers

        verify_exception(processor)

        # Kiem tra pool van hoat dong sau ValueError
        recovered = processor.process_batch(
            messages[:BATCH_SIZE]
        )

        assert recovered == reference[:BATCH_SIZE]

        print("Processing after ValueError: PASS")

        average_duration = mean(durations)

        average_throughput = (
            len(messages) / average_duration
        )

    verify_closed(processor)

    return (
        rows,
        average_duration,
        average_throughput
    )


# ==========================================
# SAVE CSV
# ==========================================

def save_results(rows):

    RESULTS_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    with RESULT_FILE.open(
        "w",
        newline="",
        encoding="utf-8-sig"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(rows[0].keys())
        )

        writer.writeheader()
        writer.writerows(rows)

    print("\nCSV saved:", RESULT_FILE)


# ==========================================
# MAIN
# ==========================================

def main():

    print("=" * 60)

    print("EEWS - MULTIPROCESSING VALIDATION")

    print("=" * 60)

    print("Main PID:", os.getpid())
    print("Logical CPUs:", os.cpu_count())
    print("Total messages:", TOTAL_MESSAGES)

    messages = generate_test_messages()

    print("Test data generated successfully")

    print("\nCreating reference results...")

    reference = [
        detect_p_wave(message)
        for message in messages
    ]

    verify_results(
        messages,
        reference
    )

    all_rows = []

    summary = []

    configurations = [
        ("sequential", 0)
    ] + [
        ("multiprocessing", workers)
        for workers in WORKER_CONFIGS
    ]

    for mode, workers in configurations:

        rows, duration, throughput = benchmark(
            mode,
            workers,
            messages,
            reference
        )

        all_rows.extend(rows)

        summary.append({
            "mode": mode,
            "workers": workers,
            "duration": duration,
            "throughput": throughput
        })

    baseline_duration = summary[0]["duration"]

    print("\n" + "=" * 60)

    print("FINAL SUMMARY")

    print("=" * 60)

    for item in summary:

        speedup = (
            baseline_duration / item["duration"]
        )

        print(
            f"{item['mode']} | "
            f"Workers: {item['workers']} | "
            f"Duration: {item['duration']:.6f} s | "
            f"Throughput: {item['throughput']:.2f} msg/s | "
            f"Speedup: {speedup:.4f}x"
        )

    save_results(all_rows)

    print("\nALL RESULT ASSERTIONS PASSED")
    print("Review active worker PID counts above.")


if __name__ == "__main__":

    mp.freeze_support()

    main()
