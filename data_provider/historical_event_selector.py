
import argparse
import csv
import json

from collections import Counter
from pathlib import Path
from urllib.parse import urlparse, parse_qs

from obspy import UTCDateTime, read_events

PROJECT_ROOT = Path(__file__).resolve().parent.parent

CONFIG_PATH = (
    PROJECT_ROOT
    / "data_provider"
    / "config"
    / "real_data_config.json"
)

PROFILE_ORDER = [
    "PILOT",
    "SMALL",
    "MEDIUM",
    "LARGE",
    "FULL",
]


def load_config():
    with CONFIG_PATH.open("r", encoding="utf-8") as f:
        return json.load(f)


def extract_event_id(event):
    resource_id = str(event.resource_id)

    parsed = urlparse(resource_id)
    params = parse_qs(parsed.query)

    if params.get("eventid"):
        return params["eventid"][0]

    return resource_id.rsplit("/", 1)[-1]


def load_catalog(config):
    dataset_root = PROJECT_ROOT / config["dataset_root"]

    catalog_path = (
        dataset_root / config["catalog"]["file"]
    )

    if not catalog_path.is_file():
        raise FileNotFoundError(catalog_path)

    catalog = read_events(str(catalog_path))

    expected = config["catalog"]["expected_events"]

    if len(catalog) != expected:
        raise ValueError(
            f"Catalog count mismatch: "
            f"expected={expected}, actual={len(catalog)}"
        )

    start_time = UTCDateTime(
        config["catalog"]["start_time"]
    )

    end_time = UTCDateTime(
        config["catalog"]["end_time"]
    )

    min_magnitude = config["catalog"]["minimum_magnitude"]

    events = []
    seen_ids = set()

    for event in catalog:
        origin = event.preferred_origin()
        magnitude = event.preferred_magnitude()

        if origin is None or magnitude is None:
            continue

        if event.event_type != "earthquake":
            continue

        if any(
            value is None
            for value in [
                origin.time,
                origin.latitude,
                origin.longitude,
                origin.depth,
                magnitude.mag,
            ]
        ):
            continue

        if not start_time <= origin.time <= end_time:
            continue

        if magnitude.mag < min_magnitude:
            continue

        event_id = extract_event_id(event)

        if event_id in seen_ids:
            continue

        seen_ids.add(event_id)

        events.append({
            "event_id": event_id,
            "origin_time": str(origin.time),
            "latitude": float(origin.latitude),
            "longitude": float(origin.longitude),
            "depth_km": float(origin.depth) / 1000,
            "magnitude": float(magnitude.mag),
            "magnitude_type": magnitude.magnitude_type or "",
            "evaluation_mode": origin.evaluation_mode or "",
            "event_type": str(event.event_type),
            "catalog_provider": "USGS",
            "resource_id": str(event.resource_id),
        })

    events.sort(
        key=lambda e: (
            UTCDateTime(e["origin_time"]).timestamp,
            e["event_id"],
        ),
        reverse=True,
    )

    excluded_count = len(catalog) - len(events)

    expected_eligible = (
        config["catalog"]["expected_eligible_events"]
    )

    expected_excluded = (
        config["catalog"]["expected_excluded_events"]
    )

    print(f"Catalog events: {len(catalog)}")
    print(f"Eligible unique earthquakes: {len(events)}")
    print(f"Excluded events: {excluded_count}")

    if len(events) != expected_eligible:
        raise ValueError(
            f"Eligible event count mismatch: "
            f"expected={expected_eligible}, "
            f"actual={len(events)}"
        )

    if excluded_count != expected_excluded:
        raise ValueError(
            f"Excluded event count mismatch: "
            f"expected={expected_excluded}, "
            f"actual={excluded_count}"
        )

    print("Catalog quality validation: PASS")

    return events



def select_events(events, config, profile_name):
    if profile_name not in PROFILE_ORDER:
        raise ValueError(f"Unknown profile: {profile_name}")

    profile = config["profiles"][profile_name]
    selection_mode = profile["selection_mode"]

    if selection_mode == "all":
        target = len(events)

        if target != profile["events"]:
            raise ValueError(
                f"FULL profile count mismatch: "
                f"configured={profile['events']}, "
                f"eligible={target}"
            )
    else:
        target = profile["events"]

    if target > len(events):
        raise ValueError(
            f"Insufficient eligible events: "
            f"target={target}, available={len(events)}"
        )

    selected = []
    selected_ids = set()

    def add_event(event):
        event_id = event["event_id"]

        if len(selected) >= target:
            return

        if event_id in selected_ids:
            return

        selected.append(event)
        selected_ids.add(event_id)

    # Preserve the most recent pilot events.
    pilot_count = config["profiles"]["PILOT"]["events"]

    for event in events[:min(pilot_count, target)]:
        add_event(event)

    if selection_mode == "latest":
        for event in events:
            add_event(event)

        return selected

    # Prioritize stronger earthquakes.
    # Within each magnitude group, prefer recent events.
    for magnitude_group in [7, 6, 5]:
        for event in events:
            magnitude = event["magnitude"]

            if magnitude_group == 7:
                matched = magnitude >= 7
            else:
                matched = (
                    magnitude_group
                    <= magnitude
                    < magnitude_group + 1
                )

            if matched:
                add_event(event)

            if len(selected) == target:
                return selected

    # Fallback for any remaining eligible events.
    for event in events:
        add_event(event)

    return selected

def save_selection(events, config, profile_name):
    output_dir = (
        PROJECT_ROOT
        / config["dataset_root"]
        / "manifests"
    )

    output_dir.mkdir(parents=True, exist_ok=True)

    output_path = (
        output_dir
        / f"selected_events_{profile_name.lower()}.csv"
    )

    fieldnames = [
        "selection_rank",
        "profile",
        "event_id",
        "origin_time",
        "latitude",
        "longitude",
        "depth_km",
        "magnitude",
        "magnitude_type",
        "evaluation_mode",
        "event_type",
        "catalog_provider",
        "resource_id",
    ]

    with output_path.open(
        "w",
        newline="",
        encoding="utf-8",
    ) as f:

        writer = csv.DictWriter(
            f,
            fieldnames=fieldnames,
        )

        writer.writeheader()

        for rank, event in enumerate(events, start=1):
            writer.writerow({
                "selection_rank": rank,
                "profile": profile_name,
                **event,
            })

    return output_path


def print_summary(events, config, profile_name):
    distribution = Counter(
        int(event["magnitude"])
        for event in events
    )

    stations_per_event = (
        config["profiles"][profile_name]
        ["stations_per_event"]
    )

    duration = (
        config["travel_time"]["pre_arrival_seconds"]
        + config["travel_time"]["post_arrival_seconds"]
    )

    windows_per_station = (
        duration // config["waveform"]["window_seconds"]
    )

    print("\n" + "=" * 60)
    print("EVENT SELECTION SUMMARY")
    print("=" * 60)

    print(f"Profile: {profile_name}")
    print(f"Selected events: {len(events)}")

    print(
        "Unique event IDs:",
        len({e["event_id"] for e in events}),
    )

    print(
        "Magnitude distribution:",
        dict(sorted(distribution.items())),
    )

    print(f"Stations per event: {stations_per_event}")

    print(
        "Target waveform requests:",
        len(events) * stations_per_event,
    )

    print(
        "Target waveform windows:",
        len(events)
        * stations_per_event
        * windows_per_station,
    )

    print("\nFirst five selected events:")

    for event in events[:5]:
        print(
            f"{event['event_id']} | "
            f"{event['origin_time']} | "
            f"M{event['magnitude']:.2f} | "
            f"Depth={event['depth_km']:.2f} km"
        )


def main():
    parser = argparse.ArgumentParser(
        description="Select real earthquake events from 2026"
    )

    parser.add_argument(
        "--profile",
        choices=PROFILE_ORDER,
        default="PILOT",
    )

    args = parser.parse_args()

    config = load_config()
    events = load_catalog(config)

    selected = select_events(
        events,
        config,
        args.profile,
    )

    expected = config["profiles"][args.profile]["events"]

    if len(selected) != expected:
        raise RuntimeError("Event selection count mismatch")

    if len({e["event_id"] for e in selected}) != expected:
        raise RuntimeError("Duplicate event IDs detected")

    output_path = save_selection(
        selected,
        config,
        args.profile,
    )

    print_summary(
        selected,
        config,
        args.profile,
    )

    print(f"\nManifest: {output_path}")
    print("Event selection: PASS")


if __name__ == "__main__":
    main()
