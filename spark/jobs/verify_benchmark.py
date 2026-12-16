
import csv
import json
import time

from collections import Counter
from pathlib import Path

from kafka import KafkaConsumer, TopicPartition


BASE_DIR = Path(__file__).resolve().parents[2]

RESULTS_DIR = (
    BASE_DIR / "experiments" / "distributed_results"
)

TOPICS = [
    "seismic_ingestion",
    "seismic_raw_python_test",
    "seismic_raw_spark_test"
]

WORKLOADS = {
    "DS-W1": 1200,
    "DS-W2": 6000,
    "DS-W3": 18000
}

SCENARIOS = {
    "DS-S1": "seismic_raw_python_test",
    "DS-S2": "seismic_raw_spark_test",
    "DS-S3": "seismic_raw_spark_test"
}


def read_topic(topic, run_ids):

    consumer = KafkaConsumer(
        bootstrap_servers="localhost:9092",
        group_id=None,
        enable_auto_commit=False
    )

    result = {
        run_id: Counter()
        for run_id in run_ids
    }

    try:

        partitions = [
            TopicPartition(topic, p)
            for p in sorted(
                consumer.partitions_for_topic(topic) or []
            )
        ]

        if not partitions:
            raise RuntimeError(f"Topic not found: {topic}")

        consumer.assign(partitions)

        starts = consumer.beginning_offsets(partitions)
        ends = consumer.end_offsets(partitions)

        for partition in partitions:
            consumer.seek(partition, starts[partition])

        deadline = time.monotonic() + 180

        while True:

            if all(
                consumer.position(p) >= ends[p]
                for p in partitions
            ):
                break

            if time.monotonic() >= deadline:
                raise TimeoutError(topic)

            batches = consumer.poll(
                timeout_ms=500,
                max_records=2000
            )

            for partition, messages in batches.items():

                for message in messages:

                    if message.offset >= ends[partition]:
                        continue

                    try:
                        event = json.loads(message.value)
                    except (ValueError, TypeError):
                        continue

                    if not isinstance(event, dict):
                        continue

                    run_id = event.get("run_id")

                    if run_id in result:
                        result[run_id][
                            event.get("event_id")
                        ] += 1

    finally:

        consumer.close()

    return result


def main():

    with open(
        RESULTS_DIR / "performance_results.csv",
        encoding="utf-8-sig"
    ) as file:

        rows = list(csv.DictReader(file))

    expected_cases = {
        (scenario, workload)
        for scenario in SCENARIOS
        for workload in WORKLOADS
    }

    actual_cases = {
        (row["scenario"], row["workload"])
        for row in rows
    }

    assert len(rows) == 9
    assert actual_cases == expected_cases

    run_ids = {row["run_id"] for row in rows}

    assert len(run_ids) == 9

    topic_data = {}

    for topic in TOPICS:

        print(f"Reading {topic}...", flush=True)

        topic_data[topic] = read_topic(
            topic, run_ids
        )

    results = []

    for row in rows:

        run_id = row["run_id"]
        scenario = row["scenario"]
        workload = row["workload"]

        expected = WORKLOADS[workload]

        expected_ids = {
            f"{run_id}-{i:06d}"
            for i in range(1, expected + 1)
        }

        for topic in (
            "seismic_ingestion",
            SCENARIOS[scenario]
        ):

            counts = topic_data[topic][run_id]

            missing = len(
                expected_ids - set(counts)
            )

            unexpected = len(
                set(counts) - expected_ids
            )

            duplicates = sum(
                count - 1
                for count in counts.values()
            )

            passed = (
                missing == 0
                and unexpected == 0
                and duplicates == 0
                and sum(counts.values()) == expected
                and row["status"] == "PASS"
                and int(row["expected_messages"]) == expected
                and int(row["received_messages"]) == expected
            )

            result = {
                "scenario": scenario,
                "workload": workload,
                "run_id": run_id,
                "topic": topic,
                "expected": expected,
                "received": sum(counts.values()),
                "missing": missing,
                "duplicates": duplicates,
                "unexpected": unexpected,
                "status": "PASS" if passed else "FAIL"
            }

            results.append(result)

            print(
                scenario,
                workload,
                topic,
                result["status"]
            )

    output = RESULTS_DIR / "benchmark_validation.csv"

    with open(
        output,
        "w",
        newline="",
        encoding="utf-8-sig"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(results[0])
        )

        writer.writeheader()
        writer.writerows(results)

    passed_count = sum(
        row["status"] == "PASS"
        for row in results
    )

    print("\n===== BENCHMARK VALIDATION =====")
    print(f"Passed: {passed_count}/{len(results)}")
    print(f"Results saved: {output}")

    return 0 if passed_count == len(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
