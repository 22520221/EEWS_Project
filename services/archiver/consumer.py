import json

import os

from kafka import KafkaConsumer, KafkaProducer
from archiver import (
    archive_event,
    create_archive_confirmation
)
from storage_writer import save_event

BOOTSTRAP_SERVERS = os.getenv(
    "BOOTSTRAP_SERVERS",
    "localhost:9092"
)

INPUT_TOPIC = os.getenv(
    "INPUT_TOPIC",
    "seismic_raw"
)

OUTPUT_TOPIC = os.getenv(
    "OUTPUT_TOPIC",
    "archive_events"
)

CONSUMER_GROUP = os.getenv(
    "CONSUMER_GROUP",
    "archiver_group"
)

AUTO_OFFSET_RESET = os.getenv(
    "AUTO_OFFSET_RESET",
    "latest"
)

# ==========================================
# FAULT INJECTION CONFIGURATION
# ==========================================

FAULT_MODE = os.getenv("FAULT_MODE", "none")
FAULT_RUN_ID = os.getenv("FAULT_RUN_ID", "")
FAULT_SEQUENCE = os.getenv("FAULT_SEQUENCE", "0")


def validate_fault_config():

    if FAULT_MODE not in (
        "none",
        "before_commit",
        "after_commit"
    ):
        raise ValueError("Invalid FAULT_MODE")

    if FAULT_MODE == "none":
        return

    if (
        INPUT_TOPIC != "offset_test_seismic_raw"
        or OUTPUT_TOPIC != "offset_test_archive_events"
        or CONSUMER_GROUP != "offset_test_archiver_group"
        or os.getenv("STORAGE_DIR") != "/data/seismic"
        or os.getenv("ENABLE_OFFSET_TEST_FAULTS") != "1"
    ):
        raise ValueError(
            "Fault injection is restricted to offset tests"
        )

    if (
        len(FAULT_RUN_ID) != 8
        or any(
            c not in "0123456789ABCDEF"
            for c in FAULT_RUN_ID
        )
    ):
        raise ValueError("Invalid FAULT_RUN_ID")

    if (
        not FAULT_SEQUENCE.isascii()
        or not FAULT_SEQUENCE.isdigit()
        or not 1 <= int(FAULT_SEQUENCE) <= 999999
    ):
        raise ValueError("Invalid FAULT_SEQUENCE")


def inject_fault(stage, message):

    if FAULT_MODE != stage:
        return

    if message.get("run_id") != FAULT_RUN_ID:
        return

    if message.get("sequence") != int(FAULT_SEQUENCE):
        return

    print(
        f"FAULT_INJECTED | "
        f"Stage: {stage} | "
        f"Run ID: {FAULT_RUN_ID} | "
        f"Event ID: {message.get('event_id')} | "
        f"Exit code: 99",
        flush=True
    )

    os._exit(99)

# ==========================================
# VALIDATE CONFIGURATION
# ==========================================

def validate_config():

    if not INPUT_TOPIC.strip():
        raise ValueError(
            "INPUT_TOPIC khong duoc de trong"
        )

    if not OUTPUT_TOPIC.strip():
        raise ValueError(
            "OUTPUT_TOPIC khong duoc de trong"
        )

    if INPUT_TOPIC == OUTPUT_TOPIC:
        raise ValueError(
            "INPUT_TOPIC va OUTPUT_TOPIC "
            "khong duoc trung nhau"
        )

    if not CONSUMER_GROUP.strip():
        raise ValueError(
            "CONSUMER_GROUP khong duoc de trong"
        )

    if AUTO_OFFSET_RESET not in (
        "earliest",
        "latest",
        "none"
    ):
        raise ValueError(
            "AUTO_OFFSET_RESET khong hop le"
        )

def main():

    validate_config()
    validate_fault_config()

    print("Fault mode:", FAULT_MODE)

    print("Dang khoi tao Archiver...")
    print("Bootstrap servers:", BOOTSTRAP_SERVERS)
    print("Input topic:", INPUT_TOPIC)
    print("Output topic:", OUTPUT_TOPIC)
    print("Consumer group:", CONSUMER_GROUP)
    print("Auto offset reset:", AUTO_OFFSET_RESET)

    consumer = KafkaConsumer(
        INPUT_TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP,
        auto_offset_reset=AUTO_OFFSET_RESET,
        enable_auto_commit=False,
        value_deserializer=lambda value: json.loads(
            value.decode("utf-8")
        )
    )

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(
            value,
            ensure_ascii=False
        ).encode("utf-8"),
        acks="all",
        retries=5
    )

    print("Archiver da ket noi Kafka!")
    print(f"Dang theo doi topic: {INPUT_TOPIC}")
    print(f"Topic dau ra: {OUTPUT_TOPIC}")

    try:
        for record in consumer:
            message = record.value

            try:
                result = archive_event(message)

                storage_path = save_event(result)

                confirmation = create_archive_confirmation(
                    result,
                    storage_path
                )

                producer.send(
                    OUTPUT_TOPIC,
                    value=confirmation
                ).get(timeout=10)

                inject_fault("before_commit", message)

                consumer.commit()

                inject_fault("after_commit", message)

                print(
                    f"Archived: {result['event_id']} | "
                    f"Station: {result['station_id']} | "
                    f"Amplitude: {result['amplitude']}"
                )

                print(f"Saved to: {storage_path}")

            except Exception as error:
                print(f"Loi xu ly message: {error}")
                raise

    except KeyboardInterrupt:
        print("\nDang dung Archiver...")

    finally:
        producer.close()
        consumer.close()
        print("Da dong Archiver.")


if __name__ == "__main__":
    main()