
import json
import uuid
import time

from datetime import datetime, timezone
from kafka import KafkaProducer, KafkaConsumer, TopicPartition


INPUT_TOPIC = "seismic_ingestion"
OUTPUT_TOPIC = "seismic_raw_spark_test"
BOOTSTRAP = "localhost:9092"

run_id = uuid.uuid4().hex[:8].upper()

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    acks="all",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8")
)

consumer = KafkaConsumer(
    bootstrap_servers=BOOTSTRAP,
    enable_auto_commit=False,
    group_id=None,
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

partitions = [
    TopicPartition(OUTPUT_TOPIC, p)
    for p in sorted(consumer.partitions_for_topic(OUTPUT_TOPIC))
]

consumer.assign(partitions)
consumer.seek_to_end(*partitions)

for partition in partitions:
    consumer.position(partition)

expected = {}
received = {}
invalid_ids = set()

print(f"Run ID: {run_id}")

try:
    # Send 6 valid and 4 invalid records

    for i in range(1, 11):

        station_id = f"st{i % 3 + 1:03d}"

        event = {
            "schema_version": "1.0",
            "event_type": "seismic.raw",
            "event_id": f"{run_id}-{i:06d}",
            "run_id": run_id,
            "sequence": i,
            "timestamp": datetime.now(
                timezone.utc
            ).isoformat(),
            "station_id": f" {station_id} ",
            "latitude": 10.8,
            "longitude": 106.7,
            "sampling_rate": 100,
            "channel": "HHZ",
            "data_source": "simulation",
            "amplitude": 0.8
        }

        if i == 7:
            event["station_id"] = " "

        elif i == 8:
            event["amplitude"] = -0.5

        elif i == 9:
            event["sampling_rate"] = 0

        elif i == 10:
            event["waveform"] = [0.1, 0.2, 0.8]
            event["sample_count"] = 5

        if i <= 6:
            expected[event["event_id"]] = station_id.upper()
        else:
            invalid_ids.add(event["event_id"])

        producer.send(
            INPUT_TOPIC,
            key=station_id,
            value=event
        ).get(timeout=30)

        print(f"Sent: {event['event_id']}")

    producer.flush()

    print("\nWaiting for Spark output...")

    deadline = time.monotonic() + 90
    duplicates = 0

    while time.monotonic() < deadline:

        batches = consumer.poll(timeout_ms=1000)

        for records in batches.values():
            for record in records:

                event = record.value

                if event.get("run_id") != run_id:
                    continue

                event_id = event["event_id"]

                if event_id in received:
                    duplicates += 1

                received[event_id] = event

                print(
                    f"Received: {event_id} | "
                    f"Station: {event['station_id']} | "
                    f"Partition: {record.partition}"
                )

                assert record.key.decode("utf-8") == event["station_id"]

    missing = set(expected) - set(received)
    unexpected = set(received) - set(expected)
    invalid_forwarded = invalid_ids & set(received)

    normalized = all(
        received[event_id]["station_id"] == station
        for event_id, station in expected.items()
        if event_id in received
    )

    processed_timestamp = all(
        event.get("spark_processed_at")
        for event in received.values()
    )

    print("\n===== STREAMING TEST SUMMARY =====")
    print("Input records: 10")
    print("Valid records: 6")
    print("Invalid records: 4")
    print(f"Output records: {len(received)}")
    print(f"Missing valid records: {len(missing)}")
    print(f"Unexpected records: {len(unexpected)}")
    print(f"Invalid records forwarded: {len(invalid_forwarded)}")
    print(f"Duplicate records: {duplicates}")
    print(f"Station normalization: {normalized}")
    print(f"Processed timestamp: {processed_timestamp}")

    assert not missing
    assert not unexpected
    assert not invalid_forwarded
    assert duplicates == 0
    assert normalized
    assert processed_timestamp

    print("TEST RESULT: PASS")

finally:
    producer.close()
    consumer.close()
