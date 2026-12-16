
import argparse
import csv
import math

from collections import Counter
from functools import lru_cache

from obspy import UTCDateTime
from obspy.geodetics import (
    locations2degrees,
    gps2dist_azimuth,
)
from obspy.taup import TauPyModel

from historical_event_selector import (
    PROJECT_ROOT,
    PROFILE_ORDER,
    load_config,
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

    root = (
        PROJECT_ROOT
        / config["dataset_root"]
        / "manifests"
    )

    profile = args.profile.lower()

    input_path = (
        root / f"station_candidates_{profile}.csv"
    )

    output_path = (
        root / f"station_arrivals_{profile}.csv"
    )

    travel = config["travel_time"]

    model = TauPyModel(model=travel["model"])

    @lru_cache(maxsize=10000)
    def predict(depth, distance):
        arrivals = model.get_travel_times(
            source_depth_in_km=depth,
            distance_in_degree=distance,
            phase_list=travel["phases"],
        )

        valid = [
            a for a in arrivals
            if math.isfinite(a.time) and a.time >= 0
        ]

        if not valid:
            return None

        first = min(valid, key=lambda a: a.time)

        return first.name, float(first.time)

    with input_path.open(
        encoding="utf-8",
        newline="",
    ) as file:
        reader = csv.DictReader(file)
        rows = list(reader)
        fields = reader.fieldnames

    if not rows:
        raise SystemExit("Empty candidate manifest")

    accepted = []
    rejected = Counter()

    for row in rows:
        depth = float(row["event_depth_km"])

        if not math.isfinite(depth) or not 0 <= depth < 6371:
            rejected["INVALID_DEPTH"] += 1
            continue

        event_lat = float(row["event_latitude"])
        event_lon = float(row["event_longitude"])

        station_lat = float(row["latitude"])
        station_lon = float(row["longitude"])

        distance_deg = locations2degrees(
            event_lat,
            event_lon,
            station_lat,
            station_lon,
        )

        distance_m, azimuth, back_azimuth = (
            gps2dist_azimuth(
                event_lat,
                event_lon,
                station_lat,
                station_lon,
            )
        )

        arrival = predict(depth, distance_deg)

        if arrival is None:
            rejected["NO_P_ARRIVAL"] += 1
            continue

        phase, travel_seconds = arrival

        origin = UTCDateTime(row["origin_time"])

        p_arrival = origin + travel_seconds

        start = (
            p_arrival - travel["pre_arrival_seconds"]
        )

        end = (
            p_arrival + travel["post_arrival_seconds"]
        )

        if row["epoch_start"]:
            if UTCDateTime(row["epoch_start"]) > start:
                rejected["EPOCH_START_TOO_LATE"] += 1
                continue

        if row["epoch_end"]:
            if UTCDateTime(row["epoch_end"]) < end:
                rejected["EPOCH_END_TOO_EARLY"] += 1
                continue

        row.update({
            "distance_degrees": round(distance_deg, 6),
            "distance_km": round(distance_m / 1000, 6),
            "event_to_station_azimuth": round(azimuth, 6),
            "station_to_event_azimuth": round(back_azimuth, 6),
            "travel_time_model": travel["model"],
            "p_phase": phase,
            "p_travel_time_seconds": round(travel_seconds, 6),
            "predicted_p_arrival": str(p_arrival),
            "waveform_start": str(start),
            "waveform_end": str(end),
            "duration_seconds": float(end - start),
        })

        accepted.append(row)

    assert len(rows) == (
        len(accepted) + sum(rejected.values())
    )

    if not accepted:
        raise SystemExit("No valid arrivals")

    extra_fields = [
        "distance_degrees",
        "distance_km",
        "event_to_station_azimuth",
        "station_to_event_azimuth",
        "travel_time_model",
        "p_phase",
        "p_travel_time_seconds",
        "predicted_p_arrival",
        "waveform_start",
        "waveform_end",
        "duration_seconds",
    ]

    temp_path = output_path.with_suffix(".csv.tmp")

    with temp_path.open(
        "w",
        encoding="utf-8",
        newline="",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=fields + extra_fields,
        )

        writer.writeheader()
        writer.writerows(accepted)

    temp_path.replace(output_path)

    print("=" * 60)
    print("TRAVEL TIME SUMMARY")
    print("=" * 60)

    print("Input candidates:", len(rows))
    print("Accepted arrivals:", len(accepted))
    print("Rejected candidates:", sum(rejected.values()))
    print("Rejection reasons:", dict(rejected))

    print(
        "Candidates by event:",
        dict(Counter(r["event_id"] for r in accepted)),
    )

    print(
        "Phase distribution:",
        dict(Counter(r["p_phase"] for r in accepted)),
    )

    print(
        "Travel time range:",
        min(r["p_travel_time_seconds"] for r in accepted),
        "-",
        max(r["p_travel_time_seconds"] for r in accepted),
        "seconds",
    )

    print("Manifest:", output_path)
    print("Travel time calculation: PASS")


if __name__ == "__main__":
    main()
