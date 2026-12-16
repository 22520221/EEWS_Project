
import argparse
import csv
import hashlib
import json
import math
import statistics
import subprocess
import sys
import threading
import time

from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import psutil
from kafka import KafkaConsumer, TopicPartition


ROOT = Path(__file__).resolve().parents[1]

RESULT_DIR = ROOT / "experiments/real_data_results/rd8"

REPLAY_DIR = (
    ROOT / "data_provider/data/real_2026/replay_results"
)

RESULT_FILE = RESULT_DIR / "performance_results.csv"

RATES = {
    "RW1": 20,
    "RW2": 100,
    "RW3": 300,
    "RW4": 500,
    "RW5": 1000,
}

SCENARIOS = {
    "PYTHON": 0,
    "SPARK1": 1,
    "SPARK2": 2,
}

PAYLOAD_FIELDS = (
    "schema_version",
    "event_type",
    "event_id",
    "run_id",
    "sequence",
    "timestamp",
    "station_id",
    "latitude",
    "longitude",
    "sampling_rate",
    "channel",
    "data_source",
    "signal_type",
    "amplitude",
    "amplitude_unit",
    "sample_count",
    "window_seconds",
    "waveform",
    "network",
    "station",
    "location",
    "waveform_start_time",
    "waveform_end_time",
    "source_file",
    "source_event_id",
    "dataset_name",
    "source_mode",
    "earthquake_id",
    "source_request_id",
    "window_id",
    "nslc",
    "source_sha256",
    "metadata_file",
    "workload",
    "replay_mode",
    "replay_cycle",
    "replay_seed",
)

FLOAT_FIELDS = {
    "latitude",
    "longitude",
    "sampling_rate",
    "amplitude",
    "window_seconds",
}


def fingerprint(event):

    payload = {
        key: event.get(key)
        for key in PAYLOAD_FIELDS
    }

    for key in FLOAT_FIELDS:
        if payload[key] is not None:
            payload[key] = float(payload[key])

    if isinstance(payload["waveform"], list):
        payload["waveform"] = [
            float(x) for x in payload["waveform"]
        ]

    encoded = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")

    return hashlib.sha256(encoded).hexdigest()


def monitor_resources(stop, samples):

    psutil.cpu_percent(interval=None)

    while not stop.wait(1):

        memory = psutil.virtual_memory()

        samples.append({
            "cpu": psutil.cpu_percent(interval=None),
            "ram": (
                memory.total - memory.available
            ) / 1024**2,
        })


def create_consumer(topic):

    consumer = KafkaConsumer(
        bootstrap_servers="localhost:9092",
        group_id=None,
        enable_auto_commit=False,
    )

    partitions = [
        TopicPartition(topic, p)
        for p in sorted(
            consumer.partitions_for_topic(topic) or []
        )
    ]

    if not partitions:
        consumer.close()
        raise RuntimeError(f"Topic not found: {topic}")

    consumer.assign(partitions)

    return consumer, partitions


def read_snapshot(topic):

    consumer, partitions = create_consumer(topic)

    counts = Counter()
    hashes = {}
    deadline = time.monotonic() + 180

    try:

        consumer.seek_to_beginning(*partitions)
        ends = consumer.end_offsets(partitions)

        while any(
            consumer.position(p) < ends[p]
            for p in partitions
        ):

            if time.monotonic() >= deadline:
                raise TimeoutError(topic)

            batches = consumer.poll(
                timeout_ms=500,
                max_records=1000,
            )

            for partition, records in batches.items():

                for record in records:

                    if record.offset >= ends[partition]:
                        continue

                    event = json.loads(record.value)
                    event_id = event["event_id"]

                    counts[event_id] += 1
                    hashes[event_id] = fingerprint(event)

        return counts, hashes

    finally:
        consumer.close()


def save_result(result):

    RESULT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    exists = (
        RESULT_FILE.exists()
        and RESULT_FILE.stat().st_size > 0
    )

    with RESULT_FILE.open(
        "a",
        newline="",
        encoding="utf-8-sig",
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(result),
        )

        if not exists:
            writer.writeheader()

        writer.writerow(result)


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--scenario",
        required=True,
        choices=SCENARIOS,
    )

    parser.add_argument(
        "--workload",
        default="RW3",
        choices=RATES,
    )

    parser.add_argument(
        "--duration",
        type=int,
        default=60,
    )

    parser.add_argument(
        "--input-topic",
        required=True,
    )

    parser.add_argument(
        "--output-topic",
        required=True,
    )

    parser.add_argument(
        "--timeout",
        type=int,
        default=300,
    )

    parser.add_argument(
        "--smoke-test",
        action="store_true",
    )

    args = parser.parse_args()

    if args.duration <= 0:
        parser.error("Duration must be positive")

    expected = RATES[args.workload] * args.duration

    consumer, partitions = create_consumer(
        args.output_topic
    )

    input_consumer, input_partitions = create_consumer(
        args.input_topic
    )

    try:

        if any(
            input_consumer.end_offsets(
                input_partitions
            ).values()
        ):
            raise RuntimeError("Input topic is not empty")

        if any(
            consumer.end_offsets(partitions).values()
        ):
            raise RuntimeError("Output topic is not empty")

    finally:
        input_consumer.close()

    consumer.seek_to_beginning(*partitions)

    previous_files = set(
        REPLAY_DIR.glob("replay_*.json")
    )

    counts = Counter()
    latencies = {}
    received_times = {}

    samples = []
    stop = threading.Event()

    monitor = threading.Thread(
        target=monitor_resources,
        args=(stop, samples),
        daemon=True,
    )

    print("\n===== REAL-2026 BENCHMARK =====")
    print(f"Scenario: {args.scenario}")
    print(f"Workload: {args.workload}")
    print(f"Expected: {expected}")
    print(f"Input: {args.input_topic}")
    print(f"Output: {args.output_topic}")

    monitor.start()

    start = time.monotonic()
    deadline = start + args.timeout

    process = subprocess.Popen(
        [
            sys.executable,
            "-u",
            str(
                ROOT / "data_provider"
                / "historical_replay_producer.py"
            ),
            "--workload", args.workload,
            "--duration", str(args.duration),
            "--topic", args.input_topic,
            "--seed", "42",
        ],
        cwd=ROOT,
    )

    replay = None
    run_id = None
    expected_ids = set()

    try:

        while time.monotonic() < deadline:

            batches = consumer.poll(
                timeout_ms=500,
                max_records=1000,
            )

            for records in batches.values():

                for record in records:

                    received_at = datetime.now(
                        timezone.utc
                    )

                    received_monotonic = time.monotonic()

                    event = json.loads(record.value)
                    event_id = event["event_id"]

                    counts[event_id] += 1

                    if counts[event_id] > 1:
                        continue

                    event_time = datetime.fromisoformat(
                        event["timestamp"].replace(
                            "Z", "+00:00"
                        )
                    )

                    latencies[event_id] = (
                        received_at - event_time
                    ).total_seconds() * 1000

                    received_times[event_id] = (
                        received_monotonic
                    )

            if process.poll() is not None:

                if process.returncode != 0:
                    raise RuntimeError("Producer failed")

                if replay is None:

                    new_files = (
                        set(REPLAY_DIR.glob("replay_*.json"))
                        - previous_files
                    )

                    if len(new_files) != 1:
                        raise RuntimeError(
                            "Cannot identify replay result"
                        )

                    replay = json.loads(
                        next(iter(new_files)).read_text(
                            encoding="utf-8"
                        )
                    )

                    run_id = replay["run_id"]

                    expected_ids = {
                        f"{run_id}-{i:08d}"
                        for i in range(1, expected + 1)
                    }

                if expected_ids <= set(counts):
                    break

    finally:

        if process.poll() is None:
            process.terminate()
            process.wait(timeout=30)

        stop.set()
        monitor.join(timeout=3)
        consumer.close()

    if replay is None:
        raise RuntimeError("Replay result not available")

    print("\nWaiting for final Kafka writes...")
    time.sleep(5)

    print("Validating input payloads...", flush=True)

    input_counts, input_hashes = read_snapshot(
        args.input_topic
    )

    print("Validating output payloads...", flush=True)

    output_counts, output_hashes = read_snapshot(
        args.output_topic
    )

    missing = len(
        expected_ids - set(output_counts)
    )

    unexpected = len(
        set(output_counts) - expected_ids
    )

    duplicates = sum(
        n - 1 for n in output_counts.values()
    )

    input_valid = (
        set(input_counts) == expected_ids
        and all(n == 1 for n in input_counts.values())
    )

    payload_mismatches = sum(
        input_hashes.get(event_id)
        != output_hashes.get(event_id)
        for event_id in expected_ids
    )

    valid_ids = expected_ids & set(received_times)

    values = sorted(
        latencies[event_id]
        for event_id in valid_ids
    )

    duration = (
        max(received_times[i] for i in valid_ids) - start
        if valid_ids else 0
    )

    p95 = (
        values[math.ceil(len(values) * 0.95) - 1]
        if values else None
    )

    passed = (
        replay.get("status") == "PASS"
        and input_valid
        and missing == 0
        and unexpected == 0
        and duplicates == 0
        and payload_mismatches == 0
        and len(values) == expected
        and all(v >= 0 for v in values)
        and len(samples) > 0
    )

    result = {
        "measurement_time": datetime.now(
            timezone.utc
        ).isoformat(),
        "scenario": args.scenario,
        "spark_workers": SCENARIOS[args.scenario],
        "workload": args.workload,
        "run_id": run_id,
        "seed": 42,
        "target_duration_seconds": args.duration,
        "target_rate_msg_s": RATES[args.workload],
        "expected_messages": expected,
        "received_messages": len(
            expected_ids & set(output_counts)
        ),
        "missing_messages": missing,
        "duplicate_messages": duplicates,
        "unexpected_messages": unexpected,
        "input_integrity": input_valid,
        "payload_mismatches": payload_mismatches,
        "duration_seconds": round(duration, 4),
        "throughput_msg_s": round(
            len(valid_ids) / duration, 4
        ) if duration > 0 else 0,
        "latency_avg_ms": round(
            statistics.mean(values), 4
        ) if values else "",
        "latency_p95_ms": round(
            p95, 4
        ) if p95 is not None else "",
        "latency_max_ms": round(
            max(values), 4
        ) if values else "",
        "loss_rate_percent": round(
            missing / expected * 100, 4
        ),
        "cpu_avg_percent": round(
            statistics.mean(s["cpu"] for s in samples), 4
        ) if samples else "",
        "cpu_max_percent": round(
            max(s["cpu"] for s in samples), 4
        ) if samples else "",
        "ram_avg_mib": round(
            statistics.mean(s["ram"] for s in samples), 4
        ) if samples else "",
        "ram_max_mib": round(
            max(s["ram"] for s in samples), 4
        ) if samples else "",
        "resource_samples": len(samples),
        "status": "PASS" if passed else "FAIL",
    }

    if not args.smoke_test:
        save_result(result)

    print("\n===== RD8 RESULTS =====")
    print(json.dumps(result, indent=2))

    if args.smoke_test:
        print("Smoke test: not saved to benchmark CSV")
    else:
        print(f"Saved: {RESULT_FILE}")

    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
