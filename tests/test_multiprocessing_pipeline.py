
import csv
import json
import time
from collections import Counter
from pathlib import Path

from kafka import KafkaConsumer, TopicPartition


BOOTSTRAP_SERVERS = "localhost:9092"

RUN_IDS = (
    "MPSEQ01",
    "MPWORKER02",
    "MPWORKER04",
)

MESSAGES_PER_RUN = 30

READ_TIMEOUT_SECONDS = 60

RESULT_DIR = Path("experiments/scaling_results")

OUTPUT_FILE = RESULT_DIR / "multiprocessing_pipeline_validation.csv"

TOPIC_RANGES = {
    "seismic_raw": {
        0: (111278, 111308),
        1: (110745, 110775),
        2: (111187, 111217),
    },
    "p_wave_results": {
        0: (2635, 2679),
        1: (2629, 2646),
        2: (2622, 2651),
    },
    "archive_events": {
        0: (0, 295),
    },
    "alerts": {
        0: (0, 155),
    },
}


def create_consumer():
    return KafkaConsumer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=None,
        enable_auto_commit=False,
        auto_offset_reset="none",
    )


def read_topic(consumer, topic, ranges):
    print("\n" + "=" * 65)
    print("READING TOPIC:", topic)
    print("=" * 65)

    partitions = [
        TopicPartition(topic, partition)
        for partition in ranges
    ]

    consumer.assign(partitions)

    earliest = consumer.beginning_offsets(partitions)
    latest = consumer.end_offsets(partitions)

    end_offsets = {}

    for tp in partitions:
        start, end = ranges[tp.partition]

        print(
            f"Partition {tp.partition} | "
            f"Earliest: {earliest[tp]} | "
            f"Start: {start} | "
            f"End: {end} | "
            f"Latest: {latest[tp]}"
        )

        if start < earliest[tp]:
            raise RuntimeError(
                f"Required data expired: {tp}"
            )

        if end > latest[tp]:
            raise RuntimeError(
                f"Required end offset unavailable: {tp}"
            )

        consumer.seek(tp, start)
        end_offsets[tp] = end

    records = []
    matched = []
    deadline = time.monotonic() + READ_TIMEOUT_SECONDS

    while True:
        pending = [
            tp for tp in partitions
            if consumer.position(tp) < end_offsets[tp]
        ]

        if not pending:
            break

        if time.monotonic() >= deadline:
            raise TimeoutError(
                f"Timeout while reading {topic}: {pending}"
            )

        batches = consumer.poll(
            timeout_ms=1000,
            max_records=500,
        )

        for tp, messages in batches.items():
            start, end = ranges[tp.partition]

            for message in messages:
                if not start <= message.offset < end:
                    continue

                value = json.loads(
                    message.value.decode("utf-8")
                )

                records.append(value)

                if value.get("run_id") in RUN_IDS:
                    matched.append(value)

        for tp in partitions:
            if consumer.position(tp) >= end_offsets[tp]:
                consumer.pause(tp)

    print("Total records read:", len(records))
    print("Matched records:", len(matched))

    return matched


def expected_ids(topic, run_id):
    return {
        f"{run_id}-{sequence:06d}"
        for sequence in range(1, MESSAGES_PER_RUN + 1)
        if topic != "alerts" or sequence % 2 == 1
    }


def validate_record(topic, record):
    errors = []

    sequence = record.get("sequence")
    run_id = record.get("run_id")

    if (
        type(sequence) is not int
        or not 1 <= sequence <= MESSAGES_PER_RUN
    ):
        return ["Invalid sequence"]

    expected_id = f"{run_id}-{sequence:06d}"
    expected_p_wave = sequence % 2 == 1

    expected_amplitude = (
        0.810823 if expected_p_wave else 0.072968
    )

    if record.get("event_id") != expected_id:
        errors.append("Incorrect event_id")

    if record.get("amplitude") != expected_amplitude:
        errors.append("Incorrect amplitude")

    if topic == "seismic_raw":
        waveform = record.get("waveform")

        if not isinstance(waveform, list):
            errors.append("Missing waveform")

        elif len(waveform) != 1000:
            errors.append("Incorrect waveform length")

        if record.get("sample_count") != 1000:
            errors.append("Incorrect sample_count")

        if record.get("sampling_rate") != 100:
            errors.append("Incorrect sampling_rate")

        if record.get("window_seconds") != 10:
            errors.append("Incorrect window_seconds")

        expected_signal = (
            "p_wave" if expected_p_wave else "noise"
        )

        if record.get("signal_type") != expected_signal:
            errors.append("Incorrect signal_type")

    elif topic == "p_wave_results":
        if record.get("p_wave_detected") is not expected_p_wave:
            errors.append("Incorrect P-wave result")

        if record.get("detection_method") != "classic_sta_lta":
            errors.append("Incorrect detection method")

    elif topic == "archive_events":
        if record.get("storage_status") != "SAVED":
            errors.append("Storage not confirmed")

        if record.get("waveform_stored") is not True:
            errors.append("Waveform storage not confirmed")

        if not record.get("storage_file"):
            errors.append("Missing storage file")

    elif topic == "alerts":
        if not expected_p_wave:
            errors.append("Unexpected alert for noise")

        if record.get("alert_id") != f"ALERT-{expected_id}":
            errors.append("Incorrect alert_id")

        if record.get("alert_level") != "MEDIUM":
            errors.append("Incorrect alert level")

        if record.get("p_wave_detected") is not True:
            errors.append("Incorrect alert detection result")

    return errors


def validate_topic(topic, records):
    results = []

    for run_id in RUN_IDS:
        data = [
            record for record in records
            if record.get("run_id") == run_id
        ]

        ids = Counter(
            record.get("event_id")
            for record in data
        )

        expected = expected_ids(topic, run_id)

        missing = expected - set(ids)
        unexpected = set(ids) - expected

        duplicates = {
            event_id: count
            for event_id, count in ids.items()
            if count > 1
        }

        invalid_records = []

        for record in data:
            errors = validate_record(topic, record)

            if errors:
                invalid_records.append({
                    "event_id": record.get("event_id"),
                    "errors": errors,
                })

        passed = (
            len(data) == len(expected)
            and not missing
            and not unexpected
            and not duplicates
            and not invalid_records
        )

        result = {
            "topic": topic,
            "run_id": run_id,
            "expected_records": len(expected),
            "actual_records": len(data),
            "unique_ids": len(ids),
            "missing_ids": len(missing),
            "duplicate_ids": len(duplicates),
            "unexpected_ids": len(unexpected),
            "invalid_records": len(invalid_records),
            "status": "PASS" if passed else "FAIL",
        }

        results.append(result)

        print("-" * 65)
        print("Run ID:", run_id)
        print("Expected:", len(expected))
        print("Actual:", len(data))
        print("Unique IDs:", len(ids))
        print("Missing IDs:", list(missing))
        print("Duplicate IDs:", duplicates)
        print("Unexpected IDs:", list(unexpected))
        print("Invalid records:", invalid_records)
        print("Status:", result["status"])

    return results


def save_results(results):
    RESULT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    with OUTPUT_FILE.open(
        "w",
        encoding="utf-8-sig",
        newline="",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=list(results[0].keys()),
        )

        writer.writeheader()
        writer.writerows(results)

    print("CSV file:", OUTPUT_FILE)


def main():
    print("=" * 65)
    print("EEWS - MULTIPROCESSING PIPELINE VALIDATION")
    print("=" * 65)

    consumer = create_consumer()
    results = []

    try:
        for topic, ranges in TOPIC_RANGES.items():
            records = read_topic(
                consumer,
                topic,
                ranges,
            )

            results.extend(
                validate_topic(topic, records)
            )

    finally:
        consumer.close(autocommit=False)

    save_results(results)

    passed = sum(
        result["status"] == "PASS"
        for result in results
    )

    print("\n" + "=" * 65)
    print("FINAL VALIDATION SUMMARY")
    print("=" * 65)

    print("Configurations:", len(RUN_IDS))
    print("Topics:", len(TOPIC_RANGES))
    print("Validation cases:", len(results))
    print("Passed cases:", passed)
    print("Failed cases:", len(results) - passed)

    print(
        "Total expected records:",
        sum(r["expected_records"] for r in results),
    )

    print(
        "Total actual records:",
        sum(r["actual_records"] for r in results),
    )

    if passed != len(results):
        print("Overall status: FAIL")
        raise SystemExit(1)

    print("Overall status: PASS")


if __name__ == "__main__":
    main()
