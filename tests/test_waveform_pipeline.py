import json
import sys
from pathlib import Path

from kafka import KafkaProducer


# ==========================================
# PROJECT PATH
# ==========================================

ROOT_DIR = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(ROOT_DIR))

from data_provider.producer import generate_seismic_data
from data_provider.signal_generator import generate_waveform


# ==========================================
# CONFIGURATION
# ==========================================

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "seismic_raw"
RUN_ID = "WAVEPIPE01"

TEST_CASES = [
    ("noise", 0.8, "NORMAL"),
    ("p_wave", 0.2, "LOW"),
    ("p_wave", 0.6, "LOW"),
    ("p_wave", 0.8, "MEDIUM"),
    ("p_wave", 0.95, "HIGH"),
    ("noise", 0.8, "NORMAL")
]


# ==========================================
# MAIN
# ==========================================

def main():

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(
            value,
            ensure_ascii=False
        ).encode("utf-8"),
        acks="all",
        retries=5
    )

    success = 0

    print("=" * 60)
    print("EEWS - WAVEFORM PIPELINE TEST")
    print("=" * 60)

    try:

        for sequence, test_case in enumerate(
            TEST_CASES,
            start=1
        ):

            signal_type, peak, expected = test_case

            message = generate_seismic_data(
                sequence,
                RUN_ID,
                mode="waveform"
            )

            signal = generate_waveform(
                signal_type=signal_type,
                sampling_rate=100,
                window_seconds=10,
                peak_amplitude=peak,
                seed=42
            )

            message.update(signal)

            metadata = producer.send(
                TOPIC_NAME,
                value=message
            ).get(timeout=10)

            success += 1

            print(
                f"Event: {message['event_id']} | "
                f"Type: {signal_type} | "
                f"Amplitude: {message['amplitude']:.6f} | "
                f"Samples: {message['sample_count']} | "
                f"Expected: {expected} | "
                f"Partition: {metadata.partition} | "
                f"Offset: {metadata.offset}"
            )

    finally:

        producer.close()

        print("-" * 60)
        print(f"Run ID: {RUN_ID}")
        print(f"Expected messages: {len(TEST_CASES)}")
        print(f"Success messages: {success}")
        print(
            f"Unconfirmed messages: "
            f"{len(TEST_CASES) - success}"
        )
        print("=" * 60)


if __name__ == "__main__":
    main()
