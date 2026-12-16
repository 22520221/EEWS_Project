
import argparse
import json
import math

from datetime import datetime, timezone

from kafka import KafkaConsumer, KafkaProducer
from kafka import OffsetAndMetadata


STRING_FIELDS = (
    "schema_version", "event_type", "event_id",
    "run_id", "timestamp", "station_id",
    "channel", "data_source", "signal_type",
    "amplitude_unit", "network", "station",
    "location", "ingestion_mode",
    "waveform_start_time", "waveform_end_time",
    "source_file", "source_event_id", "source_run_id",

    # REAL-2026 historical replay metadata
    "dataset_name", "source_mode",
    "earthquake_id", "source_request_id",
    "window_id", "nslc", "source_sha256",
    "metadata_file", "workload", "replay_mode"
)

NUMBER_FIELDS = (
    "latitude", "longitude", "sampling_rate",
    "amplitude", "window_seconds"
)


def finite_number(value):

    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
    )


def normalize_event(data):

    if not isinstance(data, dict):
        return None

    event = {}

    for field in STRING_FIELDS:

        value = data.get(field)

        if isinstance(value, str):
            event[field] = value

    for field in NUMBER_FIELDS:

        value = data.get(field)

        if finite_number(value):
            event[field] = float(value)

    for field in (
        "sequence",
        "sample_count",
        "replay_cycle",
        "replay_seed"
    ):

        value = data.get(field)

        if type(value) is int:
            event[field] = value

    event["event_id"] = (
        event.get("event_id", "").strip()
    )

    event["station_id"] = (
        event.get("station_id", "").strip().upper()
    )

    event.setdefault("schema_version", "1.0")

    event["event_type"] = "seismic.raw"

    if not event["event_id"]:
        return None

    if not event["station_id"]:
        return None

    try:

        datetime.fromisoformat(
            event["timestamp"].replace("Z", "+00:00")
        )

    except (KeyError, ValueError):
        return None

    amplitude = event.get("amplitude")
    sampling_rate = event.get("sampling_rate")

    if not finite_number(amplitude) or amplitude < 0:
        return None

    if not finite_number(sampling_rate) or sampling_rate <= 0:
        return None

    waveform = data.get("waveform")

    if waveform is not None:

        if not isinstance(waveform, list):
            return None

        if not waveform:
            return None

        if len(waveform) != event.get("sample_count"):
            return None

        if not all(finite_number(x) for x in waveform):
            return None

        event["waveform"] = [
            float(x) for x in waveform
        ]

    event["python_processed_at"] = (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )

    return event


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9092"
    )

    parser.add_argument(
        "--input-topic",
        default="seismic_ingestion"
    )

    parser.add_argument(
        "--output-topic",
        default="seismic_raw_python_test"
    )

    parser.add_argument(
        "--group",
        default="python_ingestion_benchmark"
    )

    args = parser.parse_args()

    consumer = KafkaConsumer(
        args.input_topic,
        bootstrap_servers=args.bootstrap_servers,
        group_id=args.group,
        auto_offset_reset="latest",
        enable_auto_commit=False
    )

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        acks="all",
        retries=5,
        linger_ms=5
    )

    processed = 0
    rejected = 0

    try:

        print("\n===== PYTHON BASELINE =====")
        print(f"Input: {args.input_topic}")
        print(f"Output: {args.output_topic}")

        consumer.poll(timeout_ms=1000)

        while not consumer.assignment():
            consumer.poll(timeout_ms=1000)

        for partition in consumer.assignment():
            consumer.position(partition)

        print("PYTHON BASELINE READY", flush=True)

        while True:

            batches = consumer.poll(
                timeout_ms=100,
                max_records=500
            )

            futures = []
            offsets = {}

            for partition, messages in batches.items():

                for message in messages:

                    try:

                        data = json.loads(
                            message.value.decode("utf-8")
                        )

                        event = normalize_event(data)

                    except (ValueError, UnicodeError):

                        event = None

                    if event is None:

                        rejected += 1

                    else:

                        future = producer.send(
                            args.output_topic,
                            key=event["station_id"].encode("utf-8"),
                            value=json.dumps(
                                event,
                                ensure_ascii=False,
                                allow_nan=False
                            ).encode("utf-8")
                        )

                        futures.append(future)

                    offsets[partition] = OffsetAndMetadata(
                        message.offset + 1,
                        "",
                        -1
                    )

            for future in futures:
                future.get(timeout=30)

            if offsets:

                consumer.commit(offsets=offsets)

                processed += len(futures)

                print(
                    f"Processed: {processed} | "
                    f"Rejected: {rejected}",
                    flush=True
                )

    except KeyboardInterrupt:

        print("\nStopping Python Baseline...")

    finally:

        consumer.close(autocommit=False)
        producer.close(timeout=10)

        print(f"Total processed: {processed}")
        print(f"Total rejected: {rejected}")


if __name__ == "__main__":
    main()
