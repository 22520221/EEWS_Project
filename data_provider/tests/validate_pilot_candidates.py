
import csv
import math

from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[2]

DATASET_ROOT = (
    PROJECT_ROOT
    / "data_provider"
    / "data"
    / "real_2026"
)

MANIFEST_ROOT = DATASET_ROOT / "manifests"


def load_csv(path):
    with path.open(
        encoding="utf-8",
        newline="",
    ) as file:
        return list(csv.DictReader(file))


events = load_csv(
    MANIFEST_ROOT / "selected_events_pilot.csv"
)

candidates = load_csv(
    MANIFEST_ROOT / "station_candidates_pilot.csv"
)

expected_event_ids = {
    row["event_id"]
    for row in events
}

actual_event_ids = {
    row["event_id"]
    for row in candidates
}

expected_no_data = {
    ("us7000u6a3", "geofon"),
    ("us7000u64g", "geofon"),
}

actual_pairs = {
    (row["event_id"], row["provider"])
    for row in candidates
}

checks = []


def check(name, condition):
    passed = bool(condition)

    checks.append(passed)

    status = "PASS" if passed else "FAIL"

    print(f"[{status}] {name}")


print("=" * 60)
print("PILOT CANDIDATE MANIFEST VALIDATION")
print("=" * 60)

check(
    "01. PILOT contains 5 unique events",
    len(events) == 5
    and len(expected_event_ids) == 5,
)

check(
    "02. Candidate count is valid",
    0 < len(candidates) <= 1595,
)

check(
    "03. All 5 events have candidates",
    actual_event_ids == expected_event_ids,
)

check(
    "04. All providers are recognized",
    all(
        row["provider"] in {
            "geofon",
            "earthscope",
        }
        for row in candidates
    ),
)

check(
    "05. Both providers contribute candidates",
    {
        row["provider"]
        for row in candidates
    } == {"geofon", "earthscope"},
)

check(
    "06. No candidates from confirmed NO_DATA pairs",
    not (
        actual_pairs & expected_no_data
    ),
)

check(
    "07. All channels are BHZ",
    all(
        row["channel"] == "BHZ"
        for row in candidates
    ),
)

check(
    "08. Sampling rates are within 20-200 Hz",
    all(
        math.isfinite(
            float(row["sampling_rate_hz"])
        )
        and 20 <= float(
            row["sampling_rate_hz"]
        ) <= 200
        for row in candidates
    ),
)

check(
    "09. All latitudes are valid",
    all(
        math.isfinite(
            float(row["latitude"])
        )
        and -90 <= float(
            row["latitude"]
        ) <= 90
        for row in candidates
    ),
)

check(
    "10. All longitudes are valid",
    all(
        math.isfinite(
            float(row["longitude"])
        )
        and -180 <= float(
            row["longitude"]
        ) <= 180
        for row in candidates
    ),
)

check(
    "11. All NSLC identifiers are consistent",
    all(
        row["nslc"] == ".".join([
            row["network"],
            row["station"],
            row["location"],
            row["channel"],
        ])
        for row in candidates
    ),
)

check(
    "12. All metadata files exist",
    all(
        row["metadata_file"]
        and (
            PROJECT_ROOT
            / row["metadata_file"]
        ).is_file()
        for row in candidates
    ),
)

check(
    "13. All metadata providers match",
    all(
        Path(
            row["metadata_file"]
        ).parent.name == row["provider"]
        for row in candidates
    ),
)

check(
    "14. Metadata files match event IDs",
    all(
        Path(
            row["metadata_file"]
        ).name.startswith(
            row["event_id"] + "_"
        )
        for row in candidates
    ),
)

check(
    "15. All network and station codes exist",
    all(
        row["network"].strip()
        and row["station"].strip()
        for row in candidates
    ),
)

print()
print("=" * 60)
print("VALIDATION SUMMARY")
print("=" * 60)

print("Events:", len(actual_event_ids))
print("Candidates:", len(candidates))
print("Checks:", len(checks))
print("Passed:", sum(checks))
print("Failed:", len(checks) - sum(checks))

if not all(checks):
    print("PILOT candidate validation: FAILED")
    raise SystemExit(1)

print("PILOT candidate validation: PASS")
