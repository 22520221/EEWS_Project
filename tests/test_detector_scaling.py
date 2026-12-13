
import argparse
import json
import sys

from pathlib import Path
from kafka import KafkaProducer


ROOT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT_DIR))

from data_provider.producer import generate_seismic_data
from data_provider.signal_generator import generate_waveform


BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "seismic_raw"

PARTITION_COUNT = 3
MESSAGES_PER_PARTITION = 10

TOTAL_MESSAGES = (
    PARTITION_COUNT * MESSAGES_PER_PARTITION
)


def main():

    parser = argparse.ArgumentParser(
        description="EEWS Detector Scaling Test"
    )

    parser.add_argument(
        "--run-id",
        required=True
    )

    args = parser.parse_args()

    run_id = args.run_id

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,

        value_serializer=lambda value: json.dumps(
            value,
            ensure_ascii=False
        ).encode("utf-8"),

        acks="all",
        retries=5
    )

    success_count = 0

    partition_counts = {
        0: 0,
        1: 0,
        2: 0
    }

    print("=" * 65)
    print("EEWS - DETECTOR SCALING TEST")
    print("=" * 65)

    print(f"Run ID: {run_id}")
    print(f"Expected messages: {TOTAL_MESSAGES}")

    try:

        actual_partitions = producer.partitions_for(
            TOPIC_NAME
        )

        if actual_partitions != {0, 1, 2}:
            raise RuntimeError(
                f"Unexpected partitions: "
                f"{actual_partitions}"
            )

        for sequence in range(
            1,
            TOTAL_MESSAGES + 1
        ):

            # Phan phoi deu vao 3 partition
            partition = (
                sequence - 1
            ) % PARTITION_COUNT

            # Moi partition co 5 P-wave va 5 noise
            signal_type = (
                "p_wave"
                if sequence % 2 == 1
                else "noise"
            )

            expected = (
                signal_type == "p_wave"
            )

            message = generate_seismic_data(
                sequence,
                run_id,
                mode="waveform"
            )

            signal = generate_waveform(
                signal_type=signal_type,
                sampling_rate=100,
                window_seconds=10,
                peak_amplitude=0.8,
                seed=42
            )

            message.update(signal)

            metadata = producer.send(
                TOPIC_NAME,
                value=message,
                partition=partition
            ).get(timeout=10)

            success_count += 1

            partition_counts[
                metadata.partition
            ] += 1

            print(
                f"Event: {message['event_id']} | "
                f"Partition: {metadata.partition} | "
                f"Offset: {metadata.offset} | "
                f"Signal: {signal_type} | "
                f"Amplitude: "
                f"{message['amplitude']:.6f} | "
                f"Expected: {expected}"
            )

    finally:

        producer.close()

        print("-" * 65)
        print("TEST SUMMARY")
        print("-" * 65)

        print(f"Run ID: {run_id}")

        print(
            f"Expected messages: "
            f"{TOTAL_MESSAGES}"
        )

        print(
            f"Success messages: "
            f"{success_count}"
        )

        print(
            f"Unconfirmed messages: "
            f"{TOTAL_MESSAGES - success_count}"
        )

        for partition, count in (
            partition_counts.items()
        ):

            print(
                f"Partition {partition}: "
                f"{count} messages"
            )

        print("=" * 65)


if __name__ == "__main__":
    main()
