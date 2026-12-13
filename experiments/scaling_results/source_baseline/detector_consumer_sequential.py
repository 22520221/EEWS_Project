import json

import os

from kafka import KafkaConsumer, KafkaProducer

from detector import detect_p_wave


# ==========================================
# CONFIGURATION
# ==========================================

BOOTSTRAP_SERVERS = os.getenv(
    "BOOTSTRAP_SERVERS",
    "localhost:9092"
)

INPUT_TOPIC = "seismic_raw"
OUTPUT_TOPIC = "p_wave_results"

CONSUMER_GROUP = "p_wave_detector_live_test"

# ==========================================
# P-WAVE DETECTOR CONSUMER
# ==========================================

def main():

    print("Dang khoi tao P-Wave Detector...")

    consumer = KafkaConsumer(
        INPUT_TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="latest",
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

    print("P-Wave Detector da ket noi Kafka!")
    print(f"Dang theo doi topic: {INPUT_TOPIC}")

    try:

        for record in consumer:

            message = record.value

            try:

                # Phat hien P-wave
                result = detect_p_wave(message)

                # Gui ket qua den topic dau ra
                producer.send(
                    OUTPUT_TOPIC,
                    value=result
                ).get(timeout=10)

                # Commit offset sau khi gui ket qua thanh cong
                consumer.commit()

                print(
                    f"Event: {result['event_id']} | "
                    f"Amplitude: {result['amplitude']} | "
                    f"P-wave: {result['p_wave_detected']}"
                )

            except Exception as error:

                print(
                    f"Loi xu ly message "
                    f"{message.get('event_id')}: {error}"
                )

    except KeyboardInterrupt:

        print("\nDung P-Wave Detector...")

    finally:

        producer.close()
        consumer.close()

        print("Da dong P-Wave Detector.")


if __name__ == "__main__":
    main()
