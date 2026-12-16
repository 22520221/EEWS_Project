
import argparse
import csv
import hashlib
import json

from collections import defaultdict, Counter

from historical_event_selector import (
    PROJECT_ROOT,
    PROFILE_ORDER,
    load_config,
)


def read_csv(path):
    with path.open(encoding="utf-8", newline="") as file:
        reader = csv.DictReader(file)
        return list(reader), reader.fieldnames


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--profile",
        choices=PROFILE_ORDER,
        default="PILOT",
    )

    args = parser.parse_args()
    config = load_config()
    profile = args.profile.lower()

    dataset_root = PROJECT_ROOT / config["dataset_root"]
    root = dataset_root / "manifests"

    ranked, fields = read_csv(
        root / f"station_ranked_{profile}.csv"
    )

    arrivals, _ = read_csv(
        root / f"station_arrivals_{profile}.csv"
    )

    if not ranked:
        raise SystemExit("Empty ranked manifest")

    alternatives = defaultdict(list)

    for row in arrivals:
        alternatives[
            (row["event_id"], row["nslc"])
        ].append(row)

    window_seconds = config["waveform"]["window_seconds"]

    requests = []

    for row in ranked:
        duration = float(row["duration_seconds"])
        sampling_rate = float(row["sampling_rate_hz"])

        identity = [
            row["event_id"],
            row["nslc"],
            row["waveform_start"],
            row["waveform_end"],
        ]

        request_id = hashlib.sha256(
            json.dumps(identity).encode("utf-8")
        ).hexdigest()[:24]

        fallback = []

        for other in alternatives[
            (row["event_id"], row["nslc"])
        ]:
            if (
                other["provider"] != row["provider"]
                and other["waveform_start"] == row["waveform_start"]
                and other["waveform_end"] == row["waveform_end"]
                and float(other["sampling_rate_hz"]) == sampling_rate
            ):
                fallback.append({
                    "provider": other["provider"],
                    "metadata_file": other["metadata_file"],
                })

        waveform_path = (
            dataset_root
            / "waveforms"
            / row["event_id"]
            / f"{request_id}.mseed"
        )

        row.update({
            "request_id": request_id,
            "waveform_format": "MSEED",
            "waveform_file": waveform_path.relative_to(
                PROJECT_ROOT
            ).as_posix(),
            "expected_samples": round(
                duration * sampling_rate
            ),
            "window_seconds": window_seconds,
            "expected_windows": int(
                duration // window_seconds
            ),
            "fallback_providers": json.dumps(fallback),
            "download_status": "PENDING",
        })

        requests.append(row)

    assert len({
        r["request_id"] for r in requests
    }) == len(requests)

    output = root / f"collection_manifest_{profile}.csv"
    temp = output.with_suffix(".csv.tmp")

    extra_fields = [
        "request_id",
        "waveform_format",
        "waveform_file",
        "expected_samples",
        "window_seconds",
        "expected_windows",
        "fallback_providers",
        "download_status",
    ]

    with temp.open(
        "w", encoding="utf-8", newline=""
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=fields + extra_fields,
        )

        writer.writeheader()
        writer.writerows(requests)

    temp.replace(output)

    primary = [
        r for r in requests
        if r["selection_role"] == "PRIMARY"
    ]

    print("COLLECTION MANIFEST SUMMARY")
    print("Events:", len({
        r["event_id"] for r in requests
    }))
    print("Total requests:", len(requests))
    print("Roles:", dict(Counter(
        r["selection_role"] for r in requests
    )))
    print("Primary expected samples:", sum(
        r["expected_samples"] for r in primary
    ))
    print("Primary expected windows:", sum(
        r["expected_windows"] for r in primary
    ))
    print("Requests with fallback:", sum(
        bool(json.loads(r["fallback_providers"]))
        for r in requests
    ))
    print("Manifest:", output)
    print("Collection manifest: PASS")


if __name__ == "__main__":
    main()
