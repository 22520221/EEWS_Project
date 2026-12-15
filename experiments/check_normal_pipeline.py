
import argparse
import csv
import json

from pathlib import Path
from collections import Counter

from experiments.send_offset_test_events import calculate_hash


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--test-id", required=True)
    args = parser.parse_args()

    root = (
        Path("experiments/offset_results/runs")
        / args.test_id
    )

    with (root / "expected/events.csv").open(
        encoding="utf-8-sig", newline=""
    ) as f:
        expected = {
            row["event_id"]: row
            for row in csv.DictReader(f)
        }

    def load_records(name):
        path = root / "actual" / f"{name}.jsonl"

        return [
            json.loads(line)
            for line in path.read_text(
                encoding="utf-8"
            ).splitlines()
        ]

    raw = load_records("seismic_raw")
    detector = load_records("p_wave_results")
    archive = load_records("archive_events")
    alerts = load_records("alerts")

    results = []

    def check(name, condition):
        passed = bool(condition)

        results.append({
            "check": name,
            "status": "PASS" if passed else "FAIL"
        })

        print(
            name + ":",
            "PASS" if passed else "FAIL"
        )

    expected_ids = set(expected)

    expected_positive_ids = {
        event_id
        for event_id, row in expected.items()
        if row["signal_type"] == "p_wave"
    }

    def check_identity(name, records, ids):
        counts = Counter(
            r["event_id"] for r in records
        )

        missing = ids - set(counts)
        unexpected = set(counts) - ids

        duplicates = sum(
            count - 1
            for count in counts.values()
            if count > 1
        )

        print(
            name,
            "| Records:", len(records),
            "| Missing:", len(missing),
            "| Unexpected:", len(unexpected),
            "| Duplicates:", duplicates
        )

        check(
            name + " identity",
            not missing
            and not unexpected
            and duplicates == 0
        )

    check_identity("Raw", raw, expected_ids)
    check_identity("Detector", detector, expected_ids)
    check_identity("Archive", archive, expected_ids)
    check_identity("Alerts", alerts, expected_positive_ids)

    check(
        "Raw payload hash",
        all(
            calculate_hash(r)
            == expected.get(
                r["event_id"], {}
            ).get("payload_sha256")
            for r in raw
        )
    )

    raw_map = {
        r["event_id"]: r for r in raw
    }

    shared_fields = [
        "event_id", "run_id", "sequence",
        "station_id", "timestamp",
        "latitude", "longitude", "amplitude",
        "sampling_rate", "sample_count",
        "window_seconds"
    ]

    for name, records in [
        ("Detector", detector),
        ("Archive", archive),
        ("Alerts", alerts)
    ]:
        check(
            name + " shared payload",
            all(
                r["event_id"] in raw_map
                and all(
                    field in r
                    and field in raw_map[r["event_id"]]
                    and r[field]
                    == raw_map[r["event_id"]][field]
                    for field in shared_fields
                )
                for r in records
            )
        )

    check(
        "P-wave detection against synthetic labels",
        all(
            r["p_wave_detected"]
            is (r["event_id"] in expected_positive_ids)
            for r in detector
        )
    )

    check(
        "Archive confirmation status",
        all(
            r.get("storage_status") == "SAVED"
            and r.get("waveform_stored") is True
            and bool(r.get("storage_file"))
            for r in archive
        )
    )

    check(
        "Alert validity",
        all(
            r.get("p_wave_detected") is True
            and r.get("is_simulation") is True
            and r.get("alert_id")
            == "ALERT-" + r["event_id"]
            and r.get("alert_level")
            in ("LOW", "MEDIUM", "HIGH")
            for r in alerts
        )
    )

    passed = sum(
        r["status"] == "PASS"
        for r in results
    )

    report = {
        "test_id": args.test_id,
        "expected_records": len(expected),
        "expected_positive_signals": len(
            expected_positive_ids
        ),
        "raw_records": len(raw),
        "detector_records": len(detector),
        "archive_confirmations": len(archive),
        "alert_records": len(alerts),
        "checks": results,
        "passed": passed,
        "total_checks": len(results),
        "status": (
            "PASS"
            if passed == len(results)
            else "FAIL"
        )
    }

    output = root / "reports/kafka_validation.json"

    output.write_text(
        json.dumps(report, indent=2) + "\n",
        encoding="utf-8"
    )

    print("=" * 50)
    print("Passed:", passed, "/", len(results))
    print("Status:", report["status"])
    print("Report:", output)

    if report["status"] != "PASS":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
