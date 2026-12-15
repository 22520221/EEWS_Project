
import argparse
import csv
import json

from pathlib import Path
from verify_streaming import read_run


BASE_DIR = Path(__file__).resolve().parents[2]

RESULTS_DIR = (
    BASE_DIR / "experiments" / "distributed_results"
)

STORAGE_DIR = RESULTS_DIR / "storage"

RESULTS_FILE = RESULTS_DIR / "pipeline_validation.csv"


def main():

    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--expected", type=int, required=True)
    args = parser.parse_args()

    topics = {
        "input": "seismic_ingestion",
        "spark": "seismic_raw_spark_test",
        "detector": "p_wave_results_spark_test",
        "archive": "archive_events_spark_test",
        "alerts": "alerts_spark_test"
    }

    records = {}

    for name, topic in topics.items():

        print(f"Reading {topic}...", flush=True)

        records[name] = [
            record["event"]
            for record in read_run(topic, args.run_id)
        ]

    stored = []

    for path in STORAGE_DIR.rglob("*.jsonl"):

        with open(path, encoding="utf-8-sig") as file:

            for line in file:

                if not line.strip():
                    continue

                event = json.loads(line)

                if event.get("run_id") == args.run_id:
                    stored.append(event)

    records["stored"] = stored

    maps = {
        name: {
            event["event_id"]: event
            for event in events
        }
        for name, events in records.items()
    }

    expected_ids = {
        f"{args.run_id}-{i:06d}"
        for i in range(1, args.expected + 1)
    }

    detected_ids = {
        event["event_id"]
        for event in records["detector"]
        if event.get("p_wave_detected") is True
    }

    expected_detected_ids = {
        event["event_id"]
        for event in records["spark"]
        if event["amplitude"] >= 0.5
    }

    alert_ids = set(maps["alerts"])

    checks = {}

    for name in (
        "input",
        "spark",
        "detector",
        "archive",
        "stored"
    ):

        checks[f"{name}_count"] = (
            len(records[name]) == args.expected
        )

        checks[f"{name}_event_ids"] = (
            set(maps[name]) == expected_ids
        )

    checks["no_duplicates"] = all(
        len(records[name]) == len(maps[name])
        for name in records
    )

    checks["detection_consistency"] = (
        detected_ids == expected_detected_ids
    )

    checks["alert_consistency"] = (
        alert_ids == detected_ids
    )

    checks["archive_status"] = all(
        event.get("storage_status") == "SAVED"
        for event in records["archive"]
    )

    metadata_errors = 0

    for name in (
        "detector",
        "archive",
        "stored",
        "alerts"
    ):

        for event in records[name]:

            source = maps["spark"].get(
                event["event_id"]
            )

            if source is None:

                metadata_errors += 1
                continue

            for field in (
                "run_id",
                "station_id",
                "timestamp",
                "amplitude"
            ):

                if event.get(field) != source.get(field):

                    metadata_errors += 1
                    break

    checks["metadata_consistency"] = (
        metadata_errors == 0
    )

    passed = all(checks.values())

    print("\n===== PIPELINE SUMMARY =====")
    print(f"Run ID: {args.run_id}")

    for name, events in records.items():
        print(f"{name}: {len(events)}")

    print(f"P-wave detected: {len(detected_ids)}")

    print(
        "Normal decisions: "
        f"{len(records['detector']) - len(detected_ids)}"
    )

    print(f"Metadata errors: {metadata_errors}")

    print("\n===== VALIDATION CHECKS =====")

    for name, result in checks.items():

        print(
            f"{name}: "
            f"{'PASS' if result else 'FAIL'}"
        )

    RESULTS_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    with open(
        RESULTS_FILE,
        "w",
        newline="",
        encoding="utf-8-sig"
    ) as file:

        writer = csv.writer(file)

        writer.writerow([
            "run_id",
            "check",
            "status"
        ])

        for name, result in checks.items():

            writer.writerow([
                args.run_id,
                name,
                "PASS" if result else "FAIL"
            ])

    print(
        f"\nPassed checks: "
        f"{sum(checks.values())}/{len(checks)}"
    )

    print(f"Results saved: {RESULTS_FILE}")

    print(
        "TEST RESULT: "
        + ("PASS" if passed else "FAIL")
    )

    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
