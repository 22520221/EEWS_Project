import json
import os
import signal
import time
import multiprocessing as mp

from kafka import KafkaConsumer, KafkaProducer

from kafka.structs import (
    TopicPartition,
    OffsetAndMetadata
)

if __package__:
    from .parallel_processor import ParallelProcessor
else:
    from parallel_processor import ParallelProcessor


# ==========================================
# KAFKA CONFIGURATION
# ==========================================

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
    "p_wave_results"
)

CONSUMER_GROUP = os.getenv(
    "CONSUMER_GROUP",
    "p_wave_detector_live_test"
)

AUTO_OFFSET_RESET = os.getenv(
    "AUTO_OFFSET_RESET",
    "latest"
)

# ==========================================
# PROCESSING CONFIGURATION
# ==========================================

PROCESSING_MODE = os.getenv(
    "PROCESSING_MODE",
    "sequential"
)

PROCESS_WORKERS = int(
    os.getenv("PROCESS_WORKERS", "2")
)

BATCH_SIZE = int(
    os.getenv("BATCH_SIZE", "32")
)

POLL_TIMEOUT_MS = int(
    os.getenv("POLL_TIMEOUT_MS", "100")
)

PROCESS_START_METHOD = os.getenv(
    "PROCESS_START_METHOD",
    "spawn"
)


# ==========================================
# GRACEFUL SHUTDOWN
# ==========================================

STOP_REQUESTED = False


def request_shutdown(signum, frame):

    global STOP_REQUESTED

    STOP_REQUESTED = True

    print(
        "\nNhan tin hieu dung Detector. "
        "Dang hoan thanh batch hien tai..."
    )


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

    if PROCESSING_MODE not in (
        "sequential",
        "multiprocessing"
    ):
        raise ValueError(
            "Processing mode khong hop le"
        )

    if PROCESS_WORKERS <= 0:
        raise ValueError(
            "PROCESS_WORKERS phai lon hon 0"
        )

    if BATCH_SIZE <= 0:
        raise ValueError(
            "BATCH_SIZE phai lon hon 0"
        )

    if POLL_TIMEOUT_MS <= 0:
        raise ValueError(
            "POLL_TIMEOUT_MS phai lon hon 0"
        )

    if (
        PROCESS_START_METHOD
        not in mp.get_all_start_methods()
    ):
        raise ValueError(
            "Process start method khong hop le"
        )


# ==========================================
# CREATE COMMIT OFFSETS
# ==========================================

def build_commit_offsets(records):

    offsets = {}

    for record in records:

        partition = TopicPartition(
            record.topic,
            record.partition
        )

        next_offset = record.offset + 1

        if (
            partition not in offsets
            or next_offset > offsets[partition].offset
        ):

            offsets[partition] = OffsetAndMetadata(
                next_offset,
                "",
                -1
            )

    return offsets


# ==========================================
# VALIDATE BATCH RESULTS
# ==========================================

def validate_batch_results(records, results):

    if len(records) != len(results):

        raise RuntimeError(
            "So luong ket qua khong khop batch"
        )

    for record, result in zip(records, results):

        if not isinstance(result, dict):

            raise RuntimeError(
                "Ket qua xu ly khong hop le"
            )

        expected_id = record.value.get("event_id")

        actual_id = result.get("event_id")

        if not expected_id or expected_id != actual_id:

            raise RuntimeError(
                f"Event ID khong khop: "
                f"{expected_id} != {actual_id}"
            )


# ==========================================
# PROCESS KAFKA BATCH
# ==========================================

def process_kafka_batch(
    consumer,
    producer,
    processor,
    records
):

    if not records:
        return 0

    batch_start = time.perf_counter()

    # Lay du lieu tu Kafka Record
    messages = [
        record.value
        for record in records
    ]

    # Tinh toan Sequential hoac Multiprocessing
    results = processor.process_batch(messages)

    # Kiem tra tinh day du cua ket qua
    validate_batch_results(
        records,
        results
    )

    # Gui tat ca ket qua den Kafka
    futures = []

    for result in results:

        future = producer.send(
            OUTPUT_TOPIC,
            value=result
        )

        futures.append(future)

    # Cho Kafka xac nhan tat ca ket qua
    for future in futures:

        future.get(timeout=10)

    # Chi commit sau khi toan bo batch thanh cong
    offsets = build_commit_offsets(records)

    consumer.commit(offsets=offsets)

    # Ghi log sau khi commit thanh cong
    for result in results:

        print(
            f"Event: {result['event_id']} | "
            f"Amplitude: {result['amplitude']} | "
            f"P-wave: {result['p_wave_detected']}"
        )

    elapsed_ms = (
        time.perf_counter() - batch_start
    ) * 1000

    offset_summary = ", ".join(
        f"P{partition.partition}={offset.offset}"
        for partition, offset in sorted(
            offsets.items(),
            key=lambda item: (
                item[0].topic,
                item[0].partition
            )
        )
    )

    print(
        f"Batch completed | "
        f"Mode: {processor.mode} | "
        f"Workers: {processor.workers if processor.mode == 'multiprocessing' else 0} | "
        f"Records: {len(records)} | "
        f"Duration: {elapsed_ms:.3f} ms | "
        f"Offsets: {offset_summary}"
    )

    return len(records)


# ==========================================
# MAIN KAFKA CONSUMER
# ==========================================

def main():

    global STOP_REQUESTED

    STOP_REQUESTED = False

    validate_config()

    signal.signal(
        signal.SIGINT,
        request_shutdown
    )

    signal.signal(
        signal.SIGTERM,
        request_shutdown
    )

    consumer = None

    producer = None

    processor = None

    total_processed = 0

    total_batches = 0

    print("=" * 60)

    print("EEWS - P-WAVE DETECTOR")

    print("=" * 60)

    print("Bootstrap servers:", BOOTSTRAP_SERVERS)

    print("Input topic:", INPUT_TOPIC)

    print("Output topic:", OUTPUT_TOPIC)

    print("Consumer group:", CONSUMER_GROUP)

    print("Auto offset reset:", AUTO_OFFSET_RESET)

    print("Processing mode:", PROCESSING_MODE)

    print(
        "Process workers:",
        PROCESS_WORKERS
        if PROCESSING_MODE == "multiprocessing"
        else 0
    )

    print("Batch size:", BATCH_SIZE)

    print("Poll timeout:", POLL_TIMEOUT_MS, "ms")

    print("Start method:", PROCESS_START_METHOD)

    try:

        # Khoi tao Process Pool
        processor = ParallelProcessor(
            mode=PROCESSING_MODE,
            workers=PROCESS_WORKERS,
            start_method=PROCESS_START_METHOD
        )

        # Khoi tao Kafka Consumer
        consumer = KafkaConsumer(
            INPUT_TOPIC,
            bootstrap_servers=BOOTSTRAP_SERVERS,
            group_id=CONSUMER_GROUP,
            auto_offset_reset=AUTO_OFFSET_RESET,
            enable_auto_commit=False,
            max_poll_records=BATCH_SIZE,
            value_deserializer=lambda value: json.loads(
                value.decode("utf-8")
            )
        )

        # Khoi tao Kafka Producer
        producer = KafkaProducer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            value_serializer=lambda value: json.dumps(
                value,
                ensure_ascii=False
            ).encode("utf-8"),
            acks="all",
            retries=5
        )

        print("P-Wave Detector da ket noi Kafka!")

        print(f"Dang theo doi topic: {INPUT_TOPIC}")

        while not STOP_REQUESTED:

            # Lay mot batch tu Kafka
            polled_records = consumer.poll(
                timeout_ms=POLL_TIMEOUT_MS,
                max_records=BATCH_SIZE
            )

            if not polled_records:
                continue

            # Chuyen Dictionary thanh danh sach Record
            records = [
                record
                for partition_records
                in polled_records.values()
                for record in partition_records
            ]

            if not records:
                continue

            try:

                processed_count = process_kafka_batch(
                    consumer,
                    producer,
                    processor,
                    records
                )

                total_processed += processed_count

                total_batches += 1

            except Exception as error:

                print(
                    f"Loi xu ly batch: {error}"
                )

                print(
                    "Dung Consumer de tranh "
                    "commit vuot qua batch loi."
                )

                # Khong tiep tuc poll sau batch loi
                raise

    except KeyboardInterrupt:

        print("\nDung P-Wave Detector...")

    finally:

        # Khong tu dong commit offset khi dong
        try:

            if consumer is not None:

                consumer.close(
                    autocommit=False
                )

        finally:

            try:

                if producer is not None:

                    producer.close(timeout=10)

            finally:

                if processor is not None:

                    processor.close()

        print("=" * 60)

        print("DETECTOR SESSION SUMMARY")

        print("Total processed:", total_processed)

        print("Total batches:", total_batches)

        print("Da dong P-Wave Detector.")

        print("=" * 60)


if __name__ == "__main__":

    mp.freeze_support()

    main()
