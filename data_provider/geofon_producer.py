import argparse
import json
import math
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer


# ==========================================
# CONFIGURATION
# ==========================================

BOOTSTRAP_SERVERS = "localhost:9092"

TOPIC_NAME = "seismic_raw_geofon_test"

DEFAULT_MESSAGE_RATE = 10


# ==========================================
# LOAD JSONL DATA
# ==========================================

def load_messages(file_path):

    messages = []

    with open(
        file_path,
        "r",
        encoding="utf-8"
    ) as file:

        for line in file:

            if line.strip():

                message = json.loads(line)

                if message.get("data_source") != "geofon":

                    raise ValueError(
                        "Invalid GEOFON data source"
                    )

                if message.get("event_type") != "seismic.raw":

                    raise ValueError(
                        "Invalid event type"
                    )

                messages.append(message)

    if not messages:

        raise ValueError(
            "JSONL file is empty"
        )

    return messages


# ==========================================
# PREPARE KAFKA MESSAGE
# ==========================================

def prepare_message(
    original_message,
    run_id,
    sequence
):

    message = original_message.copy()

    # Preserve original event information
    message["source_event_id"] = (
        original_message["event_id"]
    )

    message["source_run_id"] = (
        original_message["run_id"]
    )

    # Generate new event information
    message["run_id"] = run_id

    message["sequence"] = sequence

    message["event_id"] = (
        f"{run_id}-{sequence:06d}"
    )

    # Distinguish replay from live data
    message["ingestion_mode"] = "replay"

    # Update Kafka ingestion timestamp
    message["timestamp"] = datetime.now(
        timezone.utc
    ).isoformat(
        timespec="milliseconds"
    ).replace("+00:00", "Z")

    return message


# ==========================================
# BUILD PARTITION KEY
# ==========================================

def build_message_key(message):

    return ".".join([
        message["network"],
        message["station"],
        message["location"],
        message["channel"]
    ])


# ==========================================
# SEND MESSAGES
# ==========================================

def send_messages(
    producer,
    messages,
    message_rate
):

    run_id = uuid.uuid4().hex[:8].upper()

    futures = []

    success_count = 0
    failed_count = 0

    partition_counts = {}

    print("\n--- GEOFON PRODUCER ---")

    print("Run ID:", run_id)
    print("Topic:", TOPIC_NAME)
    print("Message rate:", message_rate)
    print("Expected messages:", len(messages))

    start_time = time.perf_counter()

    for index, original_message in enumerate(
        messages
    ):

        target_time = (
            start_time
            + index / message_rate
        )

        remaining = (
            target_time
            - time.perf_counter()
        )

        if remaining > 0:

            time.sleep(remaining)

        message = prepare_message(
            original_message,
            run_id,
            index + 1
        )

        message_key = build_message_key(
            message
        )

        try:

            future = producer.send(
                TOPIC_NAME,
                key=message_key,
                value=message
            )

            futures.append((
                message["event_id"],
                future
            ))

        except Exception as error:

            failed_count += 1

            print(
                f"Send failed: "
                f"{message['event_id']} | "
                f"{error}"
            )

    # Wait for Kafka acknowledgements
    for event_id, future in futures:

        try:

            metadata = future.get(
                timeout=30
            )

            success_count += 1

            partition = metadata.partition

            partition_counts[partition] = (
                partition_counts.get(
                    partition, 0
                ) + 1
            )

            print(
                f"ACK | {event_id} | "
                f"Partition: {partition} | "
                f"Offset: {metadata.offset}"
            )

        except Exception as error:

            failed_count += 1

            print(
                f"ACK failed: "
                f"{event_id} | {error}"
            )

    elapsed = (
        time.perf_counter() - start_time
    )

    print("\n--- PRODUCER SUMMARY ---")

    print("Run ID:", run_id)

    print(
        "Expected messages:",
        len(messages)
    )

    print(
        "Successful messages:",
        success_count
    )

    print(
        "Failed messages:",
        failed_count
    )

    print(
        "Duration:",
        round(elapsed, 4),
        "seconds"
    )

    if elapsed > 0:

        print(
            "Throughput:",
            round(success_count / elapsed, 2),
            "msg/s"
        )

    print(
        "Partition distribution:",
        partition_counts
    )

    passed = (
        success_count == len(messages)
        and failed_count == 0
    )

    print(
        "\nFINAL RESULT:",
        "PASS" if passed else "FAIL"
    )

    return passed


# ==========================================
# MAIN
# ==========================================

def main():

    parser = argparse.ArgumentParser(
        description="GEOFON Kafka Producer"
    )

    parser.add_argument(
        "--input",
        required=True
    )

    parser.add_argument(
        "--rate",
        type=float,
        default=DEFAULT_MESSAGE_RATE
    )

    args = parser.parse_args()

    if (
        not math.isfinite(args.rate)
        or args.rate <= 0
    ):

        parser.error(
            "Message rate must be positive"
        )

    producer = None

    try:

        input_file = Path(args.input)

        messages = load_messages(
            input_file
        )

        print("Input file:", input_file)

        print(
            "Loaded messages:",
            len(messages)
        )

        print("Connecting to Kafka...")

        producer = KafkaProducer(
            bootstrap_servers=BOOTSTRAP_SERVERS,

            key_serializer=lambda key: (
                key.encode("utf-8")
            ),

            value_serializer=lambda value: (
                json.dumps(
                    value,
                    ensure_ascii=False,
                    allow_nan=False
                ).encode("utf-8")
            ),

            acks="all",
            retries=5,
            max_in_flight_requests_per_connection=1,
            linger_ms=5
        )

        print("Kafka connected!")

        passed = send_messages(
            producer,
            messages,
            args.rate
        )

        return 0 if passed else 1

    except Exception as error:

        print("\nERROR:", error)

        return 1

    finally:

        if producer is not None:

            producer.close(timeout=10)

        print("\nKafka Producer closed.")


if __name__ == "__main__":

    raise SystemExit(main())
