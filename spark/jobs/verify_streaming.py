
import argparse
import json

from collections import Counter
from datetime import datetime

from kafka import KafkaConsumer, TopicPartition


def read_run(topic, run_id):

    consumer = KafkaConsumer(
        bootstrap_servers="localhost:9092",
        enable_auto_commit=False,
        group_id=None
    )

    records = []

    try:

        partitions = [
            TopicPartition(topic, p)
            for p in sorted(
                consumer.partitions_for_topic(topic)
            )
        ]

        consumer.assign(partitions)

        start_offsets = consumer.beginning_offsets(
            partitions
        )

        end_offsets = consumer.end_offsets(
            partitions
        )

        for partition in partitions:

            consumer.seek(
                partition,
                start_offsets[partition]
            )

        while any(
            consumer.position(p) < end_offsets[p]
            for p in partitions
        ):

            batches = consumer.poll(
                timeout_ms=1000
            )

            for partition, messages in batches.items():

                for message in messages:

                    if message.offset >= end_offsets[partition]:
                        continue

                    event = json.loads(
                        message.value.decode("utf-8")
                    )

                    if event.get("run_id") == run_id:

                        records.append({
                            "event": event,
                            "partition": message.partition,
                            "key": (
                                message.key.decode("utf-8")
                                if message.key
                                else None
                            )
                        })

        return records

    finally:

        consumer.close()


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("--run-id", required=True)
    parser.add_argument("--expected", type=int, required=True)
    parser.add_argument("--stations", type=int, required=True)

    args = parser.parse_args()

    input_records = read_run(
        "seismic_ingestion",
        args.run_id
    )

    output_records = read_run(
        "seismic_raw_spark_test",
        args.run_id
    )

    input_map = {
        r["event"]["event_id"]: r["event"]
        for r in input_records
    }

    output_map = {
        r["event"]["event_id"]: r["event"]
        for r in output_records
    }

    expected_ids = {
        f"{args.run_id}-{i:06d}"
        for i in range(1, args.expected + 1)
    }

    missing = expected_ids - set(output_map)
    unexpected = set(output_map) - expected_ids

    input_duplicates = (
        len(input_records) - len(input_map)
    )

    output_duplicates = (
        len(output_records) - len(output_map)
    )

    stations = Counter(
        r["event"]["station_id"]
        for r in output_records
    )

    partitions = Counter(
        r["partition"]
        for r in output_records
    )

    metadata_errors = 0
    key_errors = 0
    timestamp_errors = 0

    latencies = []

    for record in output_records:

        event = record["event"]

        original = input_map.get(
            event["event_id"]
        )

        if original is not None:

            for field, value in original.items():

                expected_value = value

                if field == "station_id":
                    expected_value = value.strip().upper()

                if event.get(field) != expected_value:

                    metadata_errors += 1
                    break

        if record["key"] != event["station_id"]:

            key_errors += 1

        try:

            start = datetime.fromisoformat(
                event["timestamp"].replace(
                    "Z", "+00:00"
                )
            )

            end = datetime.fromisoformat(
                event["spark_processed_at"].replace(
                    "Z", "+00:00"
                )
            )

            latency = (
                end - start
            ).total_seconds() * 1000

            latencies.append(latency)

        except (KeyError, ValueError):

            timestamp_errors += 1

    expected_stations = {
        f"STA{i:04d}"
        for i in range(1, args.stations + 1)
    }

    checks = {
        "Input count": len(input_records) == args.expected,
        "Input event IDs": set(input_map) == expected_ids,
        "Output count": len(output_records) == args.expected,
        "Missing records": len(missing) == 0,
        "Unexpected records": len(unexpected) == 0,
        "Input duplicates": input_duplicates == 0,
        "Output duplicates": output_duplicates == 0,
        "Station coverage": set(stations) == expected_stations,
        "Payload consistency": metadata_errors == 0,
        "Kafka keys": key_errors == 0,
        "Processed timestamps": timestamp_errors == 0
    }

    print("\n===== SPARK INTEGRITY SUMMARY =====")
    print(f"Run ID: {args.run_id}")
    print(f"Input records: {len(input_records)}")
    print(f"Output records: {len(output_records)}")
    print(f"Unique stations: {len(stations)}")
    print(f"Missing records: {len(missing)}")
    print(f"Unexpected records: {len(unexpected)}")
    print(f"Input duplicates: {input_duplicates}")
    print(f"Output duplicates: {output_duplicates}")
    print(f"Metadata errors: {metadata_errors}")
    print(f"Kafka key errors: {key_errors}")
    print(f"Partition distribution: {dict(partitions)}")

    if stations:

        print(
            f"Messages per station: "
            f"{min(stations.values())} - "
            f"{max(stations.values())}"
        )

    if latencies:

        print(
            "Average Spark timestamp delay (ms): "
            f"{sum(latencies) / len(latencies):.2f}"
        )

    print("\n===== VALIDATION CHECKS =====")

    for name, passed in checks.items():

        print(
            f"{name}: "
            f"{'PASS' if passed else 'FAIL'}"
        )

    passed = all(checks.values())

    print(
        f"\nPassed checks: "
        f"{sum(checks.values())}/{len(checks)}"
    )

    print(
        "TEST RESULT: "
        + ("PASS" if passed else "FAIL")
    )

    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
