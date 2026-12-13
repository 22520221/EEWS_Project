import json

import os

from kafka import KafkaConsumer, KafkaProducer
from decision import make_decision


BOOTSTRAP_SERVERS = os.getenv(
    "BOOTSTRAP_SERVERS",
    "localhost:9092"
)

INPUT_TOPIC = "p_wave_results"
OUTPUT_TOPIC = "alerts"

CONSUMER_GROUP = "dss_group"


def main():
    print("Dang khoi tao DSS...")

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

    print("DSS da ket noi Kafka!")
    print(f"Dang theo doi topic: {INPUT_TOPIC}")
    print(f"Topic dau ra: {OUTPUT_TOPIC}")

    try:
        for record in consumer:
            message = record.value

            try:
                alert = make_decision(message)

                if alert is None:
                    consumer.commit()

                    print(
                        f"Event: {message['event_id']} | "
                        f"Amplitude: {message['amplitude']} | "
                        "Decision: NORMAL"
                    )

                    continue

                producer.send(
                    OUTPUT_TOPIC,
                    value=alert
                ).get(timeout=10)

                consumer.commit()

                print(
                    f"Alert: {alert['alert_id']} | "
                    f"Station: {alert['station_id']} | "
                    f"Amplitude: {alert['amplitude']} | "
                    f"Level: {alert['alert_level']}"
                )

            except Exception as error:
                print(f"Loi xu ly DSS: {error}")
                raise

    except KeyboardInterrupt:
        print("\nDang dung DSS...")

    finally:
        producer.close()
        consumer.close()
        print("Da dong DSS.")


if __name__ == "__main__":
    main()