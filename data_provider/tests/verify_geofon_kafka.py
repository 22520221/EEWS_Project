import argparse
import json
import math
import sys
import time

from pathlib import Path
from collections import Counter

import numpy as np

from obspy import read, UTCDateTime

from kafka import KafkaConsumer
from kafka.structs import TopicPartition


# ==========================================
# PROJECT CONFIGURATION
# ==========================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(PROJECT_ROOT))

from services.p_wave_detector.detector import (
    detect_p_wave
)


BOOTSTRAP_SERVERS = "localhost:9092"

INPUT_TOPIC = "seismic_raw_geofon_test"

OUTPUT_TOPIC = "p_wave_results_geofon_test"

EXPECTED_MESSAGES = 33

EXPECTED_SAMPLES = 6600

EXPECTED_TRIGGERED = 13

EXPECTED_NOT_TRIGGERED = 20

EXPECTED_KEY = b"GE.MORC..BHZ"

EXPECTED_PARTITION = 0


DATA_DIR = (
    PROJECT_ROOT
    / "data_provider"
    / "data"
    / "geofon"
)

JSONL_FILE = (
    DATA_DIR
    / "GE_MORC_BHZ_20261215_121148.jsonl"
)

MSEED_FILE = (
    DATA_DIR
    / "GE_MORC_BHZ_20261215_121148.mseed"
)


# ==========================================
# VALIDATION HELPER
# ==========================================

def require(condition, message):

    if not condition:

        raise AssertionError(message)


# ==========================================
# READ KAFKA TOPIC
# ==========================================

def read_topic(topic, run_id, bootstrap_servers):

    consumer = KafkaConsumer(

        bootstrap_servers=bootstrap_servers,

        group_id=None,

        enable_auto_commit=False,

        auto_offset_reset="earliest",

        allow_auto_create_topics=False
    )

    messages = []

    try:

        partitions = consumer.partitions_for_topic(
            topic
        )

        if not partitions:

            raise RuntimeError(
                f"Topic not found: {topic}"
            )

        topic_partitions = [

            TopicPartition(topic, partition)

            for partition in sorted(partitions)
        ]

        consumer.assign(topic_partitions)

        end_offsets = consumer.end_offsets(
            topic_partitions
        )

        consumer.seek_to_beginning(
            *topic_partitions
        )

        print(f"\nReading topic: {topic}")

        print(
            "Snapshot end offsets:",
            {
                tp.partition: offset
                for tp, offset in end_offsets.items()
            }
        )

        deadline = time.monotonic() + 30

        while True:

            completed = all(

                consumer.position(partition)
                >= end_offsets[partition]

                for partition in topic_partitions
            )

            if completed:

                break

            if time.monotonic() >= deadline:

                raise TimeoutError(
                    f"Timeout reading {topic}"
                )

            records = consumer.poll(
                timeout_ms=1000
            )

            for partition, batch in records.items():

                for record in batch:

                    if (
                        record.offset
                        >= end_offsets[partition]
                    ):

                        continue

                    message = json.loads(
                        record.value.decode("utf-8")
                    )

                    if message.get("run_id") != run_id:

                        continue

                    messages.append({

                        "topic": record.topic,

                        "partition": record.partition,

                        "offset": record.offset,

                        "key": record.key,

                        "message": message
                    })

        return messages

    finally:

        consumer.close()


# ==========================================
# LOAD REFERENCE DATA
# ==========================================

def load_original_messages():

    with open(
        JSONL_FILE,
        "r",
        encoding="utf-8"
    ) as file:

        return [

            json.loads(line)

            for line in file

            if line.strip()
        ]


def load_original_trace():

    stream = read(str(MSEED_FILE))

    require(
        len(stream) == 1,
        "Expected exactly one MiniSEED trace"
    )

    require(
        not stream.get_gaps(),
        "MiniSEED contains gaps or overlaps"
    )

    trace = stream[0]

    require(
        trace.stats.npts == 6638,
        "Unexpected MiniSEED sample count"
    )

    require(
        trace.stats.sampling_rate == 20,
        "Unexpected sampling rate"
    )

    require(
        trace.id == "GE.MORC..BHZ",
        "Unexpected trace ID"
    )

    return trace


# ==========================================
# VERIFY EVENT IDS
# ==========================================

def verify_event_ids(
    input_records,
    output_records,
    run_id
):

    expected_ids = {

        f"{run_id}-{sequence:06d}"

        for sequence in range(
            1,
            EXPECTED_MESSAGES + 1
        )
    }

    input_ids = Counter(

        record["message"]["event_id"]

        for record in input_records
    )

    output_ids = Counter(

        record["message"]["event_id"]

        for record in output_records
    )

    require(
        set(input_ids) == expected_ids,
        "Kafka input Event ID mismatch"
    )

    require(
        set(output_ids) == expected_ids,
        "Kafka output Event ID mismatch"
    )

    require(
        all(count == 1 for count in input_ids.values()),
        "Duplicate Kafka input Event ID"
    )

    require(
        all(count == 1 for count in output_ids.values()),
        "Duplicate Kafka output Event ID"
    )

    print("\nEvent ID integrity: PASS")

    print("Duplicate input Event IDs: 0")

    print("Duplicate output Event IDs: 0")

    print("Missing Event IDs: 0")


# ==========================================
# VERIFY PARTITION AND OFFSET
# ==========================================

def verify_kafka_locations(
    input_records,
    output_records,
    expected_start_offset
):

    ordered_records = sorted(

        input_records,

        key=lambda record:
            record["message"]["sequence"]
    )

    for index, record in enumerate(
        ordered_records
    ):

        require(
            record["key"] == EXPECTED_KEY,
            "Kafka partition key mismatch"
        )

        require(
            record["partition"] == EXPECTED_PARTITION,
            "Unexpected Kafka input partition"
        )

        expected_offset = (
            expected_start_offset + index
        )

        require(
            record["offset"] == expected_offset,
            f"Unexpected Kafka offset: "
            f"{record['offset']}"
        )

    output_locations = {

        (
            record["partition"],
            record["offset"]
        )

        for record in output_records
    }

    require(
        len(output_locations) == EXPECTED_MESSAGES,
        "Duplicate Kafka output location"
    )

    print("\nKafka partition key: PASS")

    print(
        "Partition key:",
        EXPECTED_KEY.decode("utf-8")
    )

    print("Input partition:", EXPECTED_PARTITION)

    print(
        "Input offset range:",
        expected_start_offset,
        "-",
        expected_start_offset
        + EXPECTED_MESSAGES - 1
    )

    print("Kafka offset integrity: PASS")

    print(
        "Output partition distribution:",
        dict(
            Counter(
                record["partition"]
                for record in output_records
            )
        )
    )


# ==========================================
# VERIFY SOURCE PROVENANCE
# ==========================================

def verify_source_information(
    message,
    original,
    producer_type
):

    require(
        message["ingestion_mode"] == "replay",
        "Unexpected ingestion mode"
    )

    if producer_type == "legacy":

        require(
            message["source_event_id"]
            == original["event_id"],
            "Source Event ID mismatch"
        )

        require(
            message["source_run_id"]
            == original["run_id"],
            "Source Run ID mismatch"
        )

    elif producer_type == "publisher":

        require(
            "source_event_id" not in message,
            "Unexpected source Event ID"
        )

        require(
            "source_run_id" not in message,
            "Unexpected source Run ID"
        )

    require(
        message["source_file"] == MSEED_FILE.name,
        "Source file mismatch"
    )


# ==========================================
# VERIFY INPUT MESSAGE
# ==========================================

def verify_input_message(
    message,
    original,
    trace,
    producer_type
):

    sequence = message["sequence"]

    require(
        message["schema_version"] == "1.0",
        "Invalid input schema version"
    )

    require(
        message["event_type"] == "seismic.raw",
        "Invalid input event type"
    )

    verify_source_information(
        message,
        original,
        producer_type
    )

    # Compare waveform and metadata with JSONL

    for field in (

        "waveform",

        "amplitude",

        "amplitude_unit",

        "sampling_rate",

        "sample_count",

        "window_seconds",

        "station_id",

        "network",

        "station",

        "location",

        "channel",

        "latitude",

        "longitude",

        "data_source",

        "signal_type",

        "source_file"
    ):

        require(
            message[field] == original[field],
            f"Input mismatch: {field}"
        )

    # Compare waveform directly with MiniSEED

    sample_count = message["sample_count"]

    require(
        sample_count == 200,
        "Unexpected window sample count"
    )

    require(
        len(message["waveform"]) == sample_count,
        "Waveform length mismatch"
    )

    require(
        all(
            type(value) is int
            for value in message["waveform"]
        ),
        "Waveform must contain integer counts"
    )

    start_index = (
        sequence - 1
    ) * sample_count

    end_index = start_index + sample_count

    original_waveform = trace.data[
        start_index:end_index
    ]

    actual_waveform = np.asarray(
        message["waveform"],
        dtype=np.int64
    )

    require(
        np.array_equal(
            actual_waveform,
            original_waveform
        ),
        f"MiniSEED waveform mismatch: {sequence}"
    )

    expected_amplitude = max(

        abs(int(value))

        for value in original_waveform
    )

    require(
        message["amplitude"] == expected_amplitude,
        "Amplitude mismatch"
    )

    # Verify waveform timestamps

    actual_start = UTCDateTime(
        message["waveform_start_time"]
    )

    actual_end = UTCDateTime(
        message["waveform_end_time"]
    )

    expected_start = (
        trace.stats.starttime
        + start_index / trace.stats.sampling_rate
    )

    expected_end = (
        trace.stats.starttime
        + (end_index - 1)
        / trace.stats.sampling_rate
    )

    require(
        abs(actual_start - expected_start) <= 1e-6,
        "Waveform start time mismatch"
    )

    require(
        abs(actual_end - expected_end) <= 1e-6,
        "Waveform end time mismatch"
    )

    require(
        abs(
            actual_start
            - UTCDateTime(original["waveform_start_time"])
        ) <= 1e-6,
        "JSONL start time mismatch"
    )

    require(
        abs(
            actual_end
            - UTCDateTime(original["waveform_end_time"])
        ) <= 1e-6,
        "JSONL end time mismatch"
    )

    ingestion_time = UTCDateTime(
        message["timestamp"]
    )

    require(
        ingestion_time >= actual_end,
        "Ingestion timestamp precedes waveform end"
    )

    return sample_count


# ==========================================
# VERIFY DETECTOR OUTPUT
# ==========================================

def verify_detector_output(
    message,
    original,
    actual
):

    expected = detect_p_wave(original)

    require(
        actual["schema_version"] == "1.0",
        "Invalid output schema version"
    )

    require(
        actual["event_type"] == "p_wave.result",
        "Invalid output event type"
    )

    # Verify propagated metadata

    for field in (

        "event_id",

        "run_id",

        "sequence",

        "station_id",

        "timestamp",

        "latitude",

        "longitude",

        "amplitude"
    ):

        require(
            actual[field] == message[field],
            f"Output metadata mismatch: {field}"
        )

    # Verify exact detection fields

    for field in (

        "p_wave_detected",

        "detection_method",

        "trigger_index",

        "sample_count",

        "sampling_rate",

        "window_seconds"
    ):

        require(
            actual[field] == expected[field],
            f"Detection mismatch: {field}"
        )

    require(
        type(actual["p_wave_detected"]) is bool,
        "Invalid detection result type"
    )

    require(
        actual["detection_method"] == "classic_sta_lta",
        "Unexpected detection method"
    )

    # Verify floating-point results

    for field in (

        "max_sta_lta_ratio",

        "threshold",

        "sta_seconds",

        "lta_seconds"
    ):

        require(
            math.isclose(
                actual[field],
                expected[field],
                rel_tol=1e-9,
                abs_tol=1e-9
            ),
            f"STA/LTA mismatch: {field}"
        )

    actual_trigger_time = actual[
        "trigger_time_seconds"
    ]

    expected_trigger_time = expected[
        "trigger_time_seconds"
    ]

    if expected_trigger_time is None:

        require(
            actual_trigger_time is None,
            "Unexpected trigger time"
        )

    else:

        require(
            actual_trigger_time is not None,
            "Missing trigger time"
        )

        require(
            math.isclose(
                actual_trigger_time,
                expected_trigger_time,
                rel_tol=1e-9,
                abs_tol=1e-9
            ),
            "Trigger time mismatch"
        )

    return actual["p_wave_detected"]


# ==========================================
# MAIN VERIFICATION
# ==========================================

def main():

    parser = argparse.ArgumentParser(
        description="GEOFON Kafka Integrity Verifier"
    )

    parser.add_argument(
        "--run-id",
        required=True
    )

    parser.add_argument(
        "--producer-type",
        choices=["legacy", "publisher"],
        required=True
    )

    parser.add_argument(
        "--start-offset",
        type=int,
        required=True
    )

    parser.add_argument(
        "--bootstrap-servers",
        default=BOOTSTRAP_SERVERS
    )

    parser.add_argument(
        "--input-topic",
        default=INPUT_TOPIC
    )

    parser.add_argument(
        "--output-topic",
        default=OUTPUT_TOPIC
    )

    args = parser.parse_args()

    if args.start_offset < 0:

        parser.error(
            "Start offset must not be negative"
        )

    run_id = args.run_id.upper()

    print("=" * 60)

    print("GEOFON KAFKA INTEGRITY TEST")

    print("=" * 60)

    print("Run ID:", run_id)

    print("Producer type:", args.producer_type)

    print("Input topic:", args.input_topic)

    print("Output topic:", args.output_topic)

    print("Expected start offset:", args.start_offset)

    original_messages = load_original_messages()

    trace = load_original_trace()

    input_records = read_topic(
        args.input_topic,
        run_id,
        args.bootstrap_servers
    )

    output_records = read_topic(
        args.output_topic,
        run_id,
        args.bootstrap_servers
    )

    print("\n--- MESSAGE COUNTS ---")

    print(
        "Original messages:",
        len(original_messages)
    )

    print(
        "Kafka input messages:",
        len(input_records)
    )

    print(
        "Kafka output messages:",
        len(output_records)
    )

    require(
        len(original_messages) == EXPECTED_MESSAGES,
        "Unexpected original message count"
    )

    require(
        len(input_records) == EXPECTED_MESSAGES,
        "Unexpected Kafka input message count"
    )

    require(
        len(output_records) == EXPECTED_MESSAGES,
        "Unexpected Kafka output message count"
    )

    verify_event_ids(
        input_records,
        output_records,
        run_id
    )

    verify_kafka_locations(
        input_records,
        output_records,
        args.start_offset
    )

    original_by_sequence = {

        message["sequence"]: message

        for message in original_messages
    }

    require(
        set(original_by_sequence)
        == set(range(1, EXPECTED_MESSAGES + 1)),
        "Invalid reference sequence"
    )

    output_by_id = {

        record["message"]["event_id"]:
            record["message"]

        for record in output_records
    }

    verified_samples = 0

    triggered_count = 0

    not_triggered_count = 0

    print("\n--- MESSAGE VERIFICATION ---")

    for record in sorted(

        input_records,

        key=lambda item:
            item["message"]["sequence"]
    ):

        message = record["message"]

        sequence = message["sequence"]

        require(
            message["event_id"]
            == f"{run_id}-{sequence:06d}",
            "Event ID and sequence mismatch"
        )

        original = original_by_sequence[
            sequence
        ]

        actual = output_by_id[
            message["event_id"]
        ]

        verified_samples += verify_input_message(
            message,
            original,
            trace,
            args.producer_type
        )

        triggered = verify_detector_output(
            message,
            original,
            actual
        )

        if triggered:

            triggered_count += 1

        else:

            not_triggered_count += 1

        print(

            f"Message {sequence:02d} | "

            f"Offset: {record['offset']} | "

            f"Waveform: PASS | "

            f"Timestamp: PASS | "

            f"Detection: PASS | "

            f"Triggered: {triggered}"
        )

    require(
        verified_samples == EXPECTED_SAMPLES,
        "Verified sample count mismatch"
    )

    require(
        triggered_count == EXPECTED_TRIGGERED,
        "Triggered window count mismatch"
    )

    require(
        not_triggered_count == EXPECTED_NOT_TRIGGERED,
        "Not triggered window count mismatch"
    )

    print("\n--- FINAL SUMMARY ---")

    print("Run ID:", run_id)

    print("Producer type:", args.producer_type)

    print("Verified messages:", EXPECTED_MESSAGES)

    print("Original MiniSEED samples:", trace.stats.npts)

    print("Verified samples:", verified_samples)

    print(
        "Remaining samples:",
        trace.stats.npts - verified_samples
    )

    print("Triggered windows:", triggered_count)

    print("Not triggered windows:", not_triggered_count)

    print("Duplicate messages: 0")

    print("Missing messages: 0")

    print("Event ID integrity: PASS")

    print("Waveform integrity: PASS")

    print("MiniSEED integrity: PASS")

    print("Metadata integrity: PASS")

    print("Timestamp integrity: PASS")

    print("Partition key integrity: PASS")

    print("Kafka offset integrity: PASS")

    print("Source provenance: PASS")

    print("Offline/Kafka consistency: PASS")

    print("\nFINAL RESULT: PASS")


if __name__ == "__main__":

    try:

        main()

    except Exception as error:

        print("\nERROR:", repr(error))

        print("FINAL RESULT: FAIL")

        sys.exit(1)
