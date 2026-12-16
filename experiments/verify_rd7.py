
import json
from collections import Counter
from datetime import datetime
from pathlib import Path
from statistics import mean

from kafka import KafkaConsumer, TopicPartition


RUN_ID = "BDAD13AE0CBD"
EXPECTED = 6000
ROOT = Path(__file__).resolve().parent.parent
RESULT_DIR = ROOT / "experiments/real_data_results/rd7"

TOPICS = {
    "raw": "seismic_raw_rd7",
    "detector": "p_wave_results_rd7",
    "archive": "archive_events_rd7",
    "alerts": "alerts_rd7",
}

expected_ids = {
    f"{RUN_ID}-{i:08d}"
    for i in range(1, EXPECTED + 1)
}

checks = {}


def read_topic(topic):
    consumer = KafkaConsumer(
        bootstrap_servers="localhost:9092",
        group_id=None,
        enable_auto_commit=False,
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
        consumer_timeout_ms=10000,
        max_poll_records=500,
    )

    try:
        partitions = consumer.partitions_for_topic(topic)

        if not partitions:
            raise RuntimeError(f"Topic not found: {topic}")

        tps = [
            TopicPartition(topic, p)
            for p in sorted(partitions)
        ]

        consumer.assign(tps)
        consumer.seek_to_beginning(*tps)

        ends = consumer.end_offsets(tps)
        rows = []

        while any(
            consumer.position(tp) < ends[tp]
            for tp in tps
        ):
            batches = consumer.poll(timeout_ms=1000)

            for tp, records in batches.items():
                for record in records:
                    if record.offset < ends[tp]:
                        rows.append(record.value)

            if not batches and any(
                consumer.position(tp) < ends[tp]
                for tp in tps
            ):
                raise RuntimeError(
                    f"Incomplete read: {topic}. Retry later."
                )

        return rows

    finally:
        consumer.close()


def read_storage():
    rows = []

    for path in sorted(
        (RESULT_DIR / "storage").rglob("*.jsonl")
    ):
        with path.open(encoding="utf-8") as f:
            for line in f:
                if line.strip():
                    rows.append(json.loads(line))

    return rows


def verify(name, rows, target_ids):
    selected = [
        row for row in rows
        if row.get("run_id") == RUN_ID
    ]

    counts = Counter(
        row.get("event_id") for row in selected
    )

    actual_ids = set(counts)
    missing = target_ids - actual_ids
    unexpected = actual_ids - target_ids
    duplicates = sum(n - 1 for n in counts.values())

    result = {
        "expected": len(target_ids),
        "received": len(selected),
        "unique": len(actual_ids),
        "missing": len(missing),
        "duplicates": duplicates,
        "unexpected": len(unexpected),
        "other_run_records": len(rows) - len(selected),
        "loss_percent": round(
            len(missing) / max(1, len(target_ids)) * 100,
            4,
        ),
    }

    checks[name] = (
        not missing
        and not unexpected
        and duplicates == 0
        and len(rows) == len(selected)
    )

    result["status"] = "PASS" if checks[name] else "FAIL"

    return selected, result


def parse_time(value):
    return datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )


def latency_stats(rows, field, raw_map):
    values = []

    for row in rows:
        source = raw_map.get(row.get("event_id"))

        if not source or not row.get(field):
            continue

        delta = (
            parse_time(row[field])
            - parse_time(source["timestamp"])
        ).total_seconds() * 1000

        values.append(delta)

    if not values:
        return None

    values.sort()
    p95_index = max(0, (95 * len(values) + 99) // 100 - 1)

    return {
        "samples": len(values),
        "avg_ms": round(mean(values), 4),
        "min_ms": round(values[0], 4),
        "p95_ms": round(values[p95_index], 4),
        "max_ms": round(values[-1], 4),
        "negative_samples": sum(v < 0 for v in values),
    }


def main():
    report = {
        "run_id": RUN_ID,
        "workload": "RW2",
        "expected_messages": EXPECTED,
        "stages": {},
    }

    datasets = {}

    for name in ("raw", "detector", "archive"):
        print(f"Reading {TOPICS[name]}...", flush=True)

        rows = read_topic(TOPICS[name])

        datasets[name], report["stages"][name] = verify(
            name, rows, expected_ids
        )

    print("Reading archive storage...", flush=True)

    datasets["storage"], report["stages"]["storage"] = verify(
        "storage", read_storage(), expected_ids
    )

    triggered_ids = {
        row["event_id"]
        for row in datasets["detector"]
        if row.get("p_wave_detected") is True
    }

    print("Reading alerts...", flush=True)

    alerts, report["stages"]["alerts"] = verify(
        "alerts",
        read_topic(TOPICS["alerts"]),
        triggered_ids,
    )

    valid_alerts = all(
        row.get("alert_level") == "UNVERIFIED"
        and row.get("verification_status") == "UNVERIFIED"
        and row.get("is_official_warning") is False
        and row.get("p_wave_detected") is True
        for row in alerts
    )

    checks["alert_safety"] = valid_alerts

    raw_map = {
        row["event_id"]: row
        for row in datasets["raw"]
    }

    report["detected_windows"] = len(triggered_ids)

    report["detection_trigger_percent"] = round(
        len(triggered_ids) / EXPECTED * 100, 4
    )

    report["alerts_by_provider"] = dict(
        Counter(row.get("data_source") for row in alerts)
    )

    report["latency"] = {
        "producer_to_alert": latency_stats(
            alerts, "alert_created_at", raw_map
        ),
        "producer_to_archive": latency_stats(
            datasets["storage"], "archived_at", raw_map
        ),
    }

    for name, stats in report["latency"].items():
        expected_samples = (
            len(alerts)
            if name == "producer_to_alert"
            else EXPECTED
        )

        checks[name] = (
            stats is not None
            and stats["samples"] == expected_samples
            and stats["negative_samples"] == 0
        )

    report["storage_waveform_records"] = sum(
        isinstance(row.get("waveform"), list)
        and bool(row["waveform"])
        for row in datasets["storage"]
    )

    report["checks"] = checks

    report["status"] = (
        "PASS" if all(checks.values()) else "FAIL"
    )

    RESULT_DIR.mkdir(parents=True, exist_ok=True)

    output = RESULT_DIR / "verification_RW2.json"

    output.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8",
    )

    print(json.dumps(report, indent=2))
    print(f"\nResult: {output}")

    raise SystemExit(
        0 if report["status"] == "PASS" else 1
    )


if __name__ == "__main__":
    main()
