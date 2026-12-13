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

INPUT_TOPIC = "seismic_raw"
OUTPUT_TOPIC = "archive_events"

CONSUMER_GROUP = "archiver_group"


def main():
    print("Dang khoi tao Archiver...")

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

                consumer.commit()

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