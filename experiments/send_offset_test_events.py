
import argparse
import csv
import hashlib
import json
import time

from pathlib import Path
from kafka import KafkaProducer
from data_provider.producer import generate_seismic_data


ROOT_DIR = Path(__file__).resolve().parent.parent
RUNS_DIR = ROOT_DIR / "experiments" / "offset_results" / "runs"

TOPIC = "offset_test_seismic_raw"
BOOTSTRAP_SERVERS = "localhost:9092"

MESSAGE_COUNT = 30
MESSAGE_RATE = 20
PARTITION_COUNT = 3
SEED = 42


def calculate_hash(value):
    payload = json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False
    ).encode("utf-8")

    return hashlib.sha256(payload).hexdigest()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--test-id", required=True)
    args = parser.parse_args()

    run_dir = RUNS_DIR / args.test_id

    if run_dir.resolve().parent != RUNS_DIR.resolve():
        raise ValueError("Invalid test directory")

    manifest_path = run_dir / "manifest.json"
    expected_path = run_dir / "expected" / "events.csv"
    payload_path = run_dir / "expected" / "events.jsonl"

    manifest = json.loads(
        manifest_path.read_text(encoding="utf-8-sig")
    )

    run_id = manifest["identity"]["run_id"]

    with expected_path.open(
        "r", encoding="utf-8-sig", newline=""
    ) as file:
        reader = csv.DictReader(file)
        fieldnames = reader.fieldnames

        if next(reader, None) is not None:
            raise RuntimeError("Expected events already exist")

    if payload_path.exists():
        raise RuntimeError("Payload file already exists")

    messages = [
        generate_seismic_data(
            sequence,
            run_id,
            mode="waveform",
            seed=SEED
        )
        for sequence in range(1, MESSAGE_COUNT + 1)
    ]

    rows = []

    for message in messages:
        sequence = message["sequence"]

        storage_fields = [
            "event_id", "run_id", "sequence",
            "station_id", "timestamp",
            "latitude", "longitude", "amplitude",
            "sampling_rate", "channel", "data_source",
            "waveform", "sample_count",
            "window_seconds", "signal_type"
        ]

        storage_payload = {
            key: message[key]
            for key in storage_fields
        }

        storage_payload["window_seconds"] = (
            len(message["waveform"])
            / message["sampling_rate"]
        )

        rows.append({
            "event_id": message["event_id"],
            "run_id": run_id,
            "sequence": sequence,
            "partition": (sequence - 1) % PARTITION_COUNT,
            "station_id": message["station_id"],
            "timestamp": message["timestamp"],
            "signal_type": message["signal_type"],
            "amplitude": message["amplitude"],
            "sampling_rate": message["sampling_rate"],
            "sample_count": message["sample_count"],
            "payload_sha256": calculate_hash(message),
            "storage_payload_sha256": calculate_hash(
                storage_payload
            ),
            "waveform_sha256": calculate_hash(
                message["waveform"]
            ),
            "expected_p_wave_detected": "",
            "expected_alert": "",
            "expected_alert_level": ""
        })

    with expected_path.open(
        "w", encoding="utf-8", newline=""
    ) as file:
        writer = csv.DictWriter(
            file, fieldnames=fieldnames
        )
        writer.writeheader()
        writer.writerows(rows)

    with payload_path.open(
        "x", encoding="utf-8"
    ) as file:
        for message in messages:
            file.write(
                json.dumps(
                    message,
                    ensure_ascii=False,
                    allow_nan=False
                ) + "\n"
            )

    print("Test ID:", args.test_id)
    print("Run ID:", run_id)
    print("Expected events:", len(rows))
    print("Expected data saved before sending")

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(
            value,
            ensure_ascii=False,
            allow_nan=False
        ).encode("utf-8"),
        acks="all",
        retries=5,
        linger_ms=5
    )

    futures = []
    success = 0
    failed = 0

    try:
        partitions = producer.partitions_for(TOPIC)

        if partitions != {0, 1, 2}:
            raise RuntimeError("Unexpected topic partitions")

        start = time.perf_counter()

        for index, message in enumerate(messages):
            remaining = (
                start + index / MESSAGE_RATE
                - time.perf_counter()
            )

            if remaining > 0:
                time.sleep(remaining)

            partition = index % PARTITION_COUNT

            future = producer.send(
                TOPIC,
                value=message,
                partition=partition
            )

            futures.append((message, future))

        producer.flush()

        for message, future in futures:
            try:
                metadata = future.get(timeout=10)
                success += 1

                print(
                    "SENT:",
                    message["event_id"],
                    "Partition:", metadata.partition,
                    "Offset:", metadata.offset
                )

            except Exception as error:
                failed += 1
                print("FAILED:", message["event_id"], error)

    finally:
        producer.close()

    print("=" * 50)
    print("Run ID:", run_id)
    print("Expected:", MESSAGE_COUNT)
    print("Success:", success)
    print("Failed:", failed)
    print("=" * 50)

    if success != MESSAGE_COUNT or failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
