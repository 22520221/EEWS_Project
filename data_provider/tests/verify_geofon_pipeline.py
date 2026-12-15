import json
from pathlib import Path
from collections import Counter
from kafka import KafkaConsumer, TopicPartition


def read_topic(topic):
    consumer = KafkaConsumer(
        bootstrap_servers="localhost:9092",
        group_id=None,
        enable_auto_commit=False
    )

    try:
        partitions = [
            TopicPartition(topic, p)
            for p in sorted(consumer.partitions_for_topic(topic))
        ]

        consumer.assign(partitions)
        consumer.seek_to_beginning(*partitions)

        ends = consumer.end_offsets(partitions)
        rows = []

        while any(
            consumer.position(p) < ends[p]
            for p in partitions
        ):
            batch = consumer.poll(timeout_ms=5000)

            if not batch:
                raise RuntimeError(f"Read timeout: {topic}")

            for records in batch.values():
                for record in records:
                    if record.offset < ends[
                        TopicPartition(record.topic, record.partition)
                    ]:
                        rows.append(json.loads(record.value))

        return rows

    finally:
        consumer.close()


def index_rows(rows):
    return {row["event_id"]: row for row in rows}


raw = read_topic("seismic_raw_geofon_test")
detected = read_topic("p_wave_results_geofon_test")
confirmed = read_topic("archive_events_geofon_test")
alerts = read_topic("alerts_geofon_test")

stored = [
    json.loads(line)
    for path in Path(
        "data_provider/data/geofon/archive"
    ).glob("*.jsonl")
    for line in path.read_text(
        encoding="utf-8"
    ).splitlines()
    if line.strip()
]

r = index_rows(raw)
d = index_rows(detected)
c = index_rows(confirmed)
s = index_rows(stored)
a = index_rows(alerts)

expected_alerts = {
    event_id
    for event_id, row in d.items()
    if row["p_wave_detected"]
}

common_fields = [
    "run_id", "sequence", "station_id",
    "timestamp", "amplitude",
    "latitude", "longitude"
]

archive_fields = common_fields + [
    "waveform", "sample_count", "sampling_rate",
    "channel", "data_source", "signal_type",
    "window_seconds"
]

checks = {
    "Raw messages": len(raw) == len(r) == 76,
    "Detector results": len(detected) == len(d) == 76,
    "Archive confirmations": len(confirmed) == len(c) == 76,
    "Stored records": len(stored) == len(s) == 76,
    "Alerts": len(alerts) == len(a) == 29,

    "Event ID consistency":
        set(r) == set(d) == set(c) == set(s),

    "Alert ID consistency":
        set(a) == expected_alerts,

    "Detector metadata consistency":
        all(
            all(r[k].get(f) == d[k].get(f)
                for f in common_fields)
            for k in r.keys() & d.keys()
        ),

    "Archived payload consistency":
        all(
            all(r[k].get(f) == s[k].get(f)
                for f in archive_fields)
            for k in r.keys() & s.keys()
        ),

    "Archive confirmation consistency":
        all(
            c[k].get("storage_status") == "SAVED"
            and c[k].get("waveform_stored") is True
            and all(
                c[k].get(f) == s[k].get(f)
                for f in common_fields
            )
            for k in c.keys() & s.keys()
        ),

    "Alert metadata consistency":
        all(
            all(a[k].get(f) == d[k].get(f)
                for f in common_fields)
            and a[k].get("p_wave_detected") is True
            for k in a.keys() & d.keys()
        ),

    "Waveform sample balance":
        sum(len(x["waveform"]) for x in raw)
        == sum(len(x["waveform"]) for x in stored)
        == 15200
}

print("=" * 60)
print("GEOFON PIPELINE VERIFICATION")
print("=" * 60)

for name, passed in checks.items():
    print(f"{name}: {'PASS' if passed else 'FAIL'}")

print("\n--- RUN SUMMARY ---")

for run_id in sorted({row["run_id"] for row in raw}):
    inputs = sum(x["run_id"] == run_id for x in raw)
    outputs = sum(x["run_id"] == run_id for x in detected)
    archived = sum(x["run_id"] == run_id for x in stored)
    triggered = sum(x["run_id"] == run_id for x in alerts)

    print(
        f"{run_id} | Input: {inputs} | "
        f"Detected: {outputs} | Archived: {archived} | "
        f"Alerts: {triggered}"
    )

print("\nAlert levels:",
      dict(Counter(x["alert_level"] for x in alerts)))

passed = sum(checks.values())

print(f"Passed checks: {passed}/{len(checks)}")
print("FINAL RESULT:", "PASS" if all(checks.values()) else "FAIL")

raise SystemExit(0 if all(checks.values()) else 1)