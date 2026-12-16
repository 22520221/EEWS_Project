
import argparse
import hashlib
import json
import random
import time
import uuid

from collections import Counter, deque
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer


PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATASET_ROOT = (
    PROJECT_ROOT / "data_provider/data/real_2026"
)

DATASET_FILE = (
    DATASET_ROOT / "processed/real_2026_windows.jsonl"
)

SUMMARY_FILE = (
    DATASET_ROOT / "processed/preprocessing_summary.json"
)

RESULTS_DIR = DATASET_ROOT / "replay_results"

WORKLOADS = {
    "RW1": {"rate": 20, "duration": 60},
    "RW2": {"rate": 100, "duration": 60},
    "RW3": {"rate": 300, "duration": 60},
    "RW4": {"rate": 500, "duration": 60},
    "RW5": {"rate": 1000, "duration": 60}
}

MAX_PENDING = 1000


def utc_now():
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def load_dataset(seed):
    summary = json.loads(
        SUMMARY_FILE.read_text(encoding="utf-8")
    )

    checksum = hashlib.sha256(
        DATASET_FILE.read_bytes()
    ).hexdigest()

    if checksum != summary["output_sha256"]:
        raise ValueError("Dataset SHA-256 mismatch")

    with DATASET_FILE.open(
        encoding="utf-8"
    ) as file:
        rows = [
            json.loads(line)
            for line in file
            if line.strip()
        ]

    if not rows:
        raise ValueError("Dataset is empty")

    if len(rows) != summary["output_windows"]:
        raise ValueError("Dataset window count mismatch")

    window_ids = {
        row["window_id"] for row in rows
    }

    if len(window_ids) != len(rows):
        raise ValueError("Duplicate source window IDs")

    random.Random(seed).shuffle(rows)

    return rows, checksum


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--workload",
        choices=WORKLOADS,
        default="RW1"
    )

    parser.add_argument(
        "--topic",
        default="seismic_raw_rd6"
    )

    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9092"
    )

    parser.add_argument(
        "--duration",
        type=int,
        default=None
    )

    parser.add_argument(
        "--seed",
        type=int,
        default=42
    )

    args = parser.parse_args()

    config = WORKLOADS[args.workload]

    rate = config["rate"]

    duration = (
        args.duration
        if args.duration is not None
        else config["duration"]
    )

    if duration <= 0:
        parser.error("Duration must be positive")

    expected = rate * duration

    rows, dataset_checksum = load_dataset(
        args.seed
    )

    dataset_size = len(rows)

    run_id = uuid.uuid4().hex[:12].upper()

    RESULTS_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(
            value,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":")
        ).encode("utf-8"),
        acks="all",
        enable_idempotence=True,
        retries=3,
        linger_ms=5,
        batch_size=32768,
        request_timeout_ms=30000,
        max_block_ms=30000
    )

    pending = deque()

    counters = Counter()
    partitions = Counter()
    providers = Counter()

    used_windows = set()
    used_stations = set()

    ack_latency_ms = []

    errors = []

    def record_error(error):
        counters["failed"] += 1

        if len(errors) < 10:
            errors.append(str(error))

    def collect_ack():
        future, sent_at, row = pending.popleft()

        try:
            metadata = future.get(timeout=60)

            counters["acknowledged"] += 1

            partitions[
                str(metadata.partition)
            ] += 1

            providers[row["data_source"]] += 1

            used_windows.add(row["window_id"])
            used_stations.add(row["station_id"])

            ack_latency_ms.append(
                (time.perf_counter() - sent_at)
                * 1000
            )

        except Exception as error:
            record_error(error)

    print("=" * 60)
    print("HISTORICAL REPLAY PRODUCER")
    print("=" * 60)

    print("Run ID:", run_id)
    print("Workload:", args.workload)
    print("Topic:", args.topic)
    print("Dataset windows:", dataset_size)
    print("Target rate:", rate, "msg/s")
    print("Duration:", duration, "seconds")
    print("Expected messages:", expected)
    print("Seed:", args.seed)

    started_at = utc_now()

    start = time.perf_counter()

    interrupted = False
    fatal_error = None

    try:
        for index in range(expected):

            scheduled = start + index / rate

            delay = scheduled - time.perf_counter()

            if delay > 0:
                time.sleep(delay)

            source_index = index % dataset_size
            replay_cycle = index // dataset_size

            source = rows[source_index]

            message = source.copy()

            message.update({
                "event_id": (
                    f"{run_id}-{index + 1:08d}"
                ),
                "run_id": run_id,
                "sequence": index + 1,
                "timestamp": utc_now(),

                "source_event_id": source["event_id"],
                "workload": args.workload,
                "replay_cycle": replay_cycle,
                "replay_seed": args.seed,
                "replay_mode": "historical"
            })

            counters["attempted"] += 1

            sent_at = time.perf_counter()

            try:
                future = producer.send(
                    args.topic,
                    key=message["station_id"],
                    value=message
                )

                pending.append(
                    (future, sent_at, source)
                )

                counters["submitted"] += 1

            except Exception as error:
                record_error(error)

            if len(pending) >= MAX_PENDING:
                collect_ack()

            while pending and pending[0][0].is_done:
                collect_ack()

            if (
                (index + 1) % max(1, rate * 5) == 0
                or index + 1 == expected
            ):
                print(
                    f"Progress: {index + 1}/{expected}"
                    f" | ACK: {counters['acknowledged']}"
                    f" | Failed: {counters['failed']}"
                    f" | Pending: {len(pending)}"
                )

        remaining = (
            start + duration - time.perf_counter()
        )

        if remaining > 0:
            time.sleep(remaining)

    except KeyboardInterrupt:
        interrupted = True
        print("Replay interrupted")

    except Exception as error:
        fatal_error = str(error)

    finally:
        try:
            producer.flush(timeout=60)

        except Exception as error:
            fatal_error = str(error)

        while pending:
            collect_ack()

        producer.close(timeout=10)

    elapsed = time.perf_counter() - start

    acknowledged = counters["acknowledged"]

    passed = (
        not interrupted
        and fatal_error is None
        and counters["attempted"] == expected
        and acknowledged == expected
        and counters["failed"] == 0
    )

    summary = {
        "dataset_name": "REAL-2026",
        "dataset_sha256": dataset_checksum,
        "dataset_windows": dataset_size,

        "run_id": run_id,
        "workload": args.workload,
        "topic": args.topic,
        "seed": args.seed,

        "started_at": started_at,
        "finished_at": utc_now(),

        "target_rate_msg_s": rate,
        "target_duration_seconds": duration,
        "expected_messages": expected,

        "attempted": counters["attempted"],
        "submitted": counters["submitted"],
        "acknowledged": acknowledged,
        "failed": counters["failed"],

        "unique_source_windows": len(used_windows),
        "unique_stations": len(used_stations),

        "repeated_source_windows": (
            acknowledged - len(used_windows)
        ),

        "elapsed_seconds": round(elapsed, 4),

        "throughput_msg_s": round(
            acknowledged / elapsed, 4
        ),

        "observed_ack_latency_avg_ms": round(
            sum(ack_latency_ms)
            / len(ack_latency_ms), 4
        ) if ack_latency_ms else None,

        "observed_ack_latency_max_ms": round(
            max(ack_latency_ms), 4
        ) if ack_latency_ms else None,

        "messages_by_partition": dict(partitions),
        "messages_by_provider": dict(providers),

        "interrupted": interrupted,
        "fatal_error": fatal_error,
        "errors": errors,

        "status": "PASS" if passed else "PARTIAL"
    }

    result_file = (
        RESULTS_DIR
        / f"replay_{args.workload}_{run_id}.json"
    )

    result_file.write_text(
        json.dumps(summary, indent=2),
        encoding="utf-8"
    )

    print()
    print("=" * 60)
    print("HISTORICAL REPLAY SUMMARY")
    print("=" * 60)

    print(json.dumps(summary, indent=2))

    print("Result:", result_file)

    raise SystemExit(0 if passed else 1)


if __name__ == "__main__":
    main()
