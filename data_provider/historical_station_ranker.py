
import argparse
import csv

from collections import Counter, defaultdict

from obspy.geodetics import gps2dist_azimuth

from historical_event_selector import (
    PROJECT_ROOT,
    PROFILE_ORDER,
    load_config,
)


def station_distance_km(a, b):
    distance, _, _ = gps2dist_azimuth(
        float(a["latitude"]),
        float(a["longitude"]),
        float(b["latitude"]),
        float(b["longitude"]),
    )

    return distance / 1000


def rank_key(row):
    return (
        float(row["p_travel_time_seconds"]),
        float(row["distance_km"]),
        int(row["provider_priority"]),
        -float(row["sampling_rate_hz"]),
        row["nslc"],
    )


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

    root = (
        PROJECT_ROOT
        / config["dataset_root"]
        / "manifests"
    )

    input_path = (
        root / f"station_arrivals_{profile}.csv"
    )

    output_path = (
        root / f"station_ranked_{profile}.csv"
    )

    settings = config["station_selection"]

    target = config["profiles"][
        args.profile
    ]["stations_per_event"]

    candidate_limit = (
        target * settings["candidate_multiplier"]
    )

    min_distance = settings[
        "colocation_distance_km"
    ]

    with input_path.open(
        encoding="utf-8",
        newline="",
    ) as file:
        reader = csv.DictReader(file)
        rows = list(reader)
        fields = reader.fieldnames

    if not rows:
        raise SystemExit("Empty arrival manifest")

    groups = defaultdict(list)

    for row in rows:
        groups[row["event_id"]].append(row)

    selected = []
    rejected = Counter()
    insufficient_events = []

    for event_id, candidates in sorted(
        groups.items()
    ):
        # Prefer configured provider for repeated NSLC.
        candidates.sort(
            key=lambda r: (
                int(r["provider_priority"]),
                rank_key(r),
            )
        )

        unique = {}

        for row in candidates:
            key = row["nslc"]

            if key in unique:
                rejected["DUPLICATE_NSLC"] += 1
                continue

            unique[key] = row

        ranked = sorted(
            unique.values(),
            key=rank_key,
        )

        chosen = []
        used_stations = set()

        for row in ranked:
            station_key = (
                row["network"],
                row["station"],
            )

            if (
                settings["one_channel_per_station"]
                and station_key in used_stations
            ):
                rejected["SAME_STATION"] += 1
                continue

            if any(
                station_distance_km(row, other)
                < min_distance
                for other in chosen
            ):
                rejected["COLOCATED_STATION"] += 1
                continue

            if len(chosen) >= candidate_limit:
                rejected["CANDIDATE_LIMIT"] += 1
                continue

            rank = len(chosen) + 1

            row["selection_rank"] = rank

            row["selection_role"] = (
                "PRIMARY"
                if rank <= target
                else "BACKUP"
            )

            chosen.append(row)
            used_stations.add(station_key)

        selected.extend(chosen)

        if len(chosen) < target:
            insufficient_events.append(event_id)

        print(
            event_id,
            "| Input:", len(candidates),
            "| Primary:", min(target, len(chosen)),
            "| Backup:", max(0, len(chosen) - target),
        )

    assert len(rows) == (
        len(selected) + sum(rejected.values())
    )

    if insufficient_events:
        raise SystemExit(
            f"Insufficient stations: {insufficient_events}"
        )

    temp_path = output_path.with_suffix(".csv.tmp")

    with temp_path.open(
        "w",
        encoding="utf-8",
        newline="",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=fields + [
                "selection_rank",
                "selection_role",
            ],
        )

        writer.writeheader()
        writer.writerows(selected)

    temp_path.replace(output_path)

    print("\nSTATION RANKING SUMMARY")
    print("Input:", len(rows))
    print("Selected:", len(selected))
    print("Excluded:", sum(rejected.values()))
    print("Exclusion reasons:", dict(rejected))

    print(
        "Selection roles:",
        dict(Counter(
            r["selection_role"] for r in selected
        )),
    )

    print("Manifest:", output_path)
    print("Station ranking: PASS")


if __name__ == "__main__":
    main()
