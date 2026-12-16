
import argparse
import csv
import json
import statistics
import subprocess
import sys
import time
import threading

from datetime import datetime, timezone
from pathlib import Path

import psutil
from kafka import KafkaConsumer, TopicPartition


BASE_DIR = Path(__file__).resolve().parents[1]

RESULTS_DIR = BASE_DIR / "experiments" / "distributed_results"

CONFIG_FILE = (
    BASE_DIR / "data_provider"
    / "config" / "distributed_workload.json"
)

RESULTS_FILE = RESULTS_DIR / "performance_results.csv"

SCENARIOS = {
    "DS-S1": "seismic_raw_python_test",
    "DS-S2": "seismic_raw_spark_test",
    "DS-S3": "seismic_raw_spark_test"
}


def monitor_resources(stop_event, samples):

    psutil.cpu_percent(interval=None)

    while not stop_event.wait(1):

        memory = psutil.virtual_memory()

        samples.append({
            "cpu": psutil.cpu_percent(interval=None),
            "ram": (
                memory.total - memory.available
            ) / 1024**2
        })


def save_result(result):

    RESULTS_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    exists = (
        RESULTS_FILE.exists()
        and RESULTS_FILE.stat().st_size > 0
    )

    with open(
        RESULTS_FILE,
        "a",
        newline="",
        encoding="utf-8-sig"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(result.keys())
        )

        if not exists:
            writer.writeheader()

        writer.writerow(result)


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--scenario",
        required=True,
        choices=list(SCENARIOS)
    )

    parser.add_argument(
        "--workload",
        required=True,
        choices=["DS-W1", "DS-W2", "DS-W3"]
    )

    args = parser.parse_args()

    with open(CONFIG_FILE, encoding="utf-8") as file:
        config = json.load(file)

    workload = config["workloads"][args.workload]

    expected = workload["total_messages"]

    topic = SCENARIOS[args.scenario]

    consumer = KafkaConsumer(
        bootstrap_servers="localhost:9092",
        group_id=None,
        enable_auto_commit=False
    )

    partitions = [
        TopicPartition(topic, p)
        for p in sorted(
            consumer.partitions_for_topic(topic) or []
        )
    ]

    if not partitions:
        consumer.close()
        raise RuntimeError("Output topic not found")

    consumer.assign(partitions)

    offsets = consumer.end_offsets(partitions)

    for partition in partitions:
        consumer.seek(
            partition,
            offsets[partition]
        )

    producer_csv = RESULTS_DIR / "producer_results.csv"

    def get_producer_rows():

        if not producer_csv.exists():
            return []

        with open(
            producer_csv,
            encoding="utf-8-sig"
        ) as file:
            return list(csv.DictReader(file))

    previous_runs = {
        row["run_id"]
        for row in get_producer_rows()
    }

    print("\n===== DISTRIBUTED PERFORMANCE TEST =====")
    print(f"Scenario: {args.scenario}")
    print(f"Workload: {args.workload}")
    print(f"Expected messages: {expected}")
    print(f"Output topic: {topic}")
    print("Measurement consumer ready")

    samples = []
    stop_event = threading.Event()

    monitor = threading.Thread(
        target=monitor_resources,
        args=(stop_event, samples),
        daemon=True
    )

    monitor.start()

    received = {}
    run_id = None
    producer_result = None

    start = time.monotonic()

    process = subprocess.Popen(
        [
            sys.executable,
            "-u",
            str(
                BASE_DIR / "data_provider"
                / "distributed_producer.py"
            ),
            "--workload", args.workload,
            "--topic", "seismic_ingestion",
            "--mode", "amplitude",
            "--seed", "42"
        ],
        cwd=BASE_DIR
    )

    deadline = start + 240

    try:

        while time.monotonic() < deadline:

            batches = consumer.poll(
                timeout_ms=500,
                max_records=1000
            )

            for messages in batches.values():

                for message in messages:

                    receive_time = datetime.now(
                        timezone.utc
                    )

                    receive_monotonic = time.monotonic()

                    event = json.loads(
                        message.value.decode("utf-8")
                    )

                    event_run = event.get("run_id")
                    event_id = event.get("event_id")

                    if not event_run or not event_id:
                        continue

                    if event_run in previous_runs:
                        continue

                    if event_run not in received:
                        received[event_run] = {
                            "ids": set(),
                            "duplicates": 0,
                            "latencies": [],
                            "last_received": None
                        }

                    data = received[event_run]

                    if event_id in data["ids"]:

                        data["duplicates"] += 1
                        continue

                    data["ids"].add(event_id)

                    data["last_received"] = (
                        receive_monotonic
                    )

                    try:

                        event_time = datetime.fromisoformat(
                            event["timestamp"].replace(
                                "Z", "+00:00"
                            )
                        )

                        latency = (
                            receive_time - event_time
                        ).total_seconds() * 1000

                        data["latencies"].append(latency)

                    except (KeyError, ValueError, TypeError):
                        pass

            if process.poll() is not None:

                if process.returncode != 0:
                    raise RuntimeError("Producer failed")

                new_rows = [
                    row
                    for row in get_producer_rows()
                    if row["run_id"] not in previous_runs
                    and row["workload"] == args.workload
                ]

                if len(new_rows) == 1:

                    producer_result = new_rows[0]

                    run_id = producer_result["run_id"]

                    expected_ids = {
                        f"{run_id}-{i:06d}"
                        for i in range(1, expected + 1)
                    }

                    data = received.get(run_id)

                    if data and expected_ids <= data["ids"]:
                        break

    finally:

        if process.poll() is None:
            process.terminate()
            process.wait()

        stop_event.set()
        monitor.join(timeout=3)

        consumer.close()

    if not run_id or not producer_result:
        raise RuntimeError("Producer run not identified")

    data = received.get(
        run_id,
        {
            "ids": set(),
            "duplicates": 0,
            "latencies": [],
            "last_received": None
        }
    )

    expected_ids = {
        f"{run_id}-{i:06d}"
        for i in range(1, expected + 1)
    }

    unique_count = len(
        data["ids"] & expected_ids
    )

    missing = len(
        expected_ids - data["ids"]
    )

    unexpected = len(
        data["ids"] - expected_ids
    )

    duration = (
        data["last_received"] - start
        if data["last_received"] is not None
        else 0
    )

    latencies = sorted(data["latencies"])

    p95 = (
        latencies[
            round(0.95 * (len(latencies) - 1))
        ]
        if latencies else None
    )

    passed = (
        producer_result["status"] == "PASS"
        and missing == 0
        and unexpected == 0
        and data["duplicates"] == 0
        and len(latencies) == expected
        and all(value >= 0 for value in latencies)
        and len(samples) > 0
    )

    result = {
        "measurement_time": datetime.now(
            timezone.utc
        ).isoformat(),
        "scenario": args.scenario,
        "workload": args.workload,
        "run_id": run_id,
        "expected_messages": expected,
        "received_messages": unique_count,
        "missing_messages": missing,
        "duplicate_messages": data["duplicates"],
        "unexpected_messages": unexpected,
        "duration_seconds": round(duration, 4),
        "throughput_msg_s": round(
            unique_count / duration, 4
        ) if duration > 0 else 0,
        "latency_avg_ms": round(
            statistics.mean(latencies), 4
        ) if latencies else "",
        "latency_p95_ms": round(
            p95, 4
        ) if p95 is not None else "",
        "latency_max_ms": round(
            max(latencies), 4
        ) if latencies else "",
        "loss_rate_percent": round(
            missing / expected * 100, 4
        ),
        "cpu_avg_percent": round(
            statistics.mean(
                s["cpu"] for s in samples
            ), 4
        ) if samples else "",
        "cpu_max_percent": round(
            max(s["cpu"] for s in samples), 4
        ) if samples else "",
        "ram_avg_mib": round(
            statistics.mean(
                s["ram"] for s in samples
            ), 4
        ) if samples else "",
        "ram_max_mib": round(
            max(s["ram"] for s in samples), 4
        ) if samples else "",
        "resource_samples": len(samples),
        "status": "PASS" if passed else "FAIL"
    }

    save_result(result)

    print("\n===== PERFORMANCE RESULTS =====")

    for key, value in result.items():
        print(f"{key}: {value}")

    print(f"\nResults saved: {RESULTS_FILE}")

    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
