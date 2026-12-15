
import argparse
import csv
import json
import statistics
import time

from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaConsumer, TopicPartition


BASE_DIR = Path(__file__).resolve().parents[1]
RESULTS_DIR = BASE_DIR / "experiments" / "scaling_results"

TOPICS = ["p_wave_results", "archive_events"]


def percentile(values, p):
    if not values:
        return None

    values = sorted(values)
    index = round((p / 100) * (len(values) - 1))

    return values[index]


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--scenario",
        required=True,
        choices=["S1", "S2", "S3"]
    )

    parser.add_argument(
        "--workload",
        default="W3",
        choices=["W1", "W2", "W3", "W4", "W3S"]
    )

    parser.add_argument(
        "--timeout",
        type=int,
        default=300
    )

    args = parser.parse_args()

    config_file = (
        BASE_DIR / "data_provider"
        / "config" / "workload.json"
    )

    config = json.loads(
        config_file.read_text(encoding="utf-8")
    )

    expected = config["workloads"][
        args.workload
    ]["total_messages"]

    consumer = KafkaConsumer(
        bootstrap_servers="localhost:9092",
        group_id=None,
        enable_auto_commit=False,
        value_deserializer=lambda value: json.loads(
            value.decode("utf-8")
        )
    )

    partitions = []

    for topic in TOPICS:
        ids = consumer.partitions_for_topic(topic)

        if not ids:
            consumer.close()
            raise RuntimeError(
                f"Topic unavailable: {topic}"
            )

        partitions.extend(
            TopicPartition(topic, p)
            for p in sorted(ids)
        )

    consumer.assign(partitions)

    end_offsets = consumer.end_offsets(partitions)

    for partition, offset in end_offsets.items():
        consumer.seek(partition, offset)

    data = {
        topic: {
            "ids": set(),
            "latencies": [],
            "duplicates": 0,
            "unexpected": 0,
            "first": None,
            "last": None
        }
        for topic in TOPICS
    }

    run_id = None
    expected_ids = set()

    print("=" * 55)
    print("EEWS PIPELINE PERFORMANCE MEASUREMENT")
    print(f"Scenario: {args.scenario}")
    print(f"Workload: {args.workload}")
    print(f"Expected per topic: {expected}")
    print("READY - Start Producer now")
    print("=" * 55)

    deadline = time.monotonic() + args.timeout
    completed_at = None

    try:
        while time.monotonic() < deadline:

            records = consumer.poll(
                timeout_ms=500,
                max_records=500
            )

            for _, messages in records.items():

                for message in messages:

                    received_at = datetime.now(
                        timezone.utc
                    )

                    now = time.monotonic()
                    event = message.value

                    current_run = event.get("run_id")

                    if not current_run:
                        continue

                    if run_id is None:
                        run_id = current_run

                        expected_ids = {
                            f"{run_id}-{i:06d}"
                            for i in range(1, expected + 1)
                        }

                        print(f"Run ID: {run_id}")

                    if current_run != run_id:
                        continue

                    item = data[message.topic]
                    event_id = event.get("event_id")

                    if event_id not in expected_ids:
                        item["unexpected"] += 1
                        continue

                    if event_id in item["ids"]:
                        item["duplicates"] += 1
                        continue

                    item["ids"].add(event_id)

                    if item["first"] is None:
                        item["first"] = now

                    item["last"] = now

                    timestamp = datetime.fromisoformat(
                        event["timestamp"].replace(
                            "Z", "+00:00"
                        )
                    )

                    latency = (
                        received_at - timestamp
                    ).total_seconds() * 1000

                    item["latencies"].append(latency)

                    count = len(item["ids"])

                    if count % 1000 == 0:
                        print(
                            f"{message.topic}: "
                            f"{count}/{expected}"
                        )

            if all(
                len(data[t]["ids"]) == expected
                for t in TOPICS
            ):
                if completed_at is None:
                    completed_at = time.monotonic()

                if time.monotonic() - completed_at >= 5:
                    break

    except KeyboardInterrupt:
        print("\nMeasurement interrupted.")
        print("Saving partial results...")

    finally:
        consumer.close()

    if run_id is None:
        raise RuntimeError("No experiment events received")

    RESULTS_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    output = RESULTS_DIR / "scaling_performance.csv"

    rows = []

    for topic, item in data.items():

        received = len(item["ids"])
        missing = expected - received
        latencies = item["latencies"]

        duration = (
            item["last"] - item["first"]
            if item["first"] is not None
            else 0
        )

        row = {
            "scenario": args.scenario,
            "workload": args.workload,
            "run_id": run_id,
            "topic": topic,
            "expected": expected,
            "received_unique": received,
            "missing": missing,
            "duplicates": item["duplicates"],
            "unexpected": item["unexpected"],
            "duration_seconds": round(duration, 3),
            "throughput_msg_per_sec": (
                round(received / duration, 2)
                if duration > 0 else 0
            ),
            "latency_avg_ms": (
                round(statistics.mean(latencies), 2)
                if latencies else None
            ),
            "latency_p95_ms": (
                round(percentile(latencies, 95), 2)
                if latencies else None
            ),
            "latency_max_ms": (
                round(max(latencies), 2)
                if latencies else None
            ),
            "loss_percent": round(
                missing / expected * 100, 4
            )
        }

        rows.append(row)

        print("\n" + "=" * 55)

        for key, value in row.items():
            print(f"{key}: {value}")

    exists = (
        output.exists()
        and output.stat().st_size > 0
    )

    with output.open(
        "a",
        newline="",
        encoding="utf-8-sig"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(rows[0].keys())
        )

        if not exists:
            writer.writeheader()

        writer.writerows(rows)

    print(f"\nResults saved: {output}")


if __name__ == "__main__":
    main()
