
import argparse
import csv
import math

from collections import Counter

from obspy import read_inventory

from historical_event_selector import (
    PROJECT_ROOT,
    PROFILE_ORDER,
    load_config,
)

from historical_station_selector import (
    load_selected_events,
    build_station_query,
    build_cache_path,
)

from station_negative_cache import (
    read_negative_cache,
)


CANDIDATE_FIELDS = [
    "event_id",
    "origin_time",
    "event_latitude",
    "event_longitude",
    "event_depth_km",
    "event_magnitude",
    "provider",
    "provider_priority",
    "network",
    "station",
    "location",
    "channel",
    "nslc",
    "latitude",
    "longitude",
    "elevation_m",
    "sensor_depth_m",
    "sampling_rate_hz",
    "azimuth",
    "dip",
    "epoch_start",
    "epoch_end",
    "metadata_file",
]


def is_finite_number(value):
    try:
        return math.isfinite(float(value))
    except (TypeError, ValueError):
        return False


def optional_number(value):
    if is_finite_number(value):
        return float(value)

    return ""


def validate_channel(channel, config, provider_name):
    settings = config["station_selection"]

    expected_channel = (
        config["providers"][provider_name]["channel"]
    )

    if channel.code != expected_channel:
        return "INVALID_CHANNEL"

    if not is_finite_number(channel.latitude):
        return "INVALID_LATITUDE"

    if not is_finite_number(channel.longitude):
        return "INVALID_LONGITUDE"

    if not -90 <= float(channel.latitude) <= 90:
        return "INVALID_LATITUDE"

    if not -180 <= float(channel.longitude) <= 180:
        return "INVALID_LONGITUDE"

    if not is_finite_number(channel.sample_rate):
        return "INVALID_SAMPLING_RATE"

    sample_rate = float(channel.sample_rate)

    minimum = settings["minimum_sampling_rate_hz"]
    maximum = settings["maximum_sampling_rate_hz"]

    if not minimum <= sample_rate <= maximum:
        return "SAMPLING_RATE_OUT_OF_RANGE"

    if (
        channel.start_date is not None
        and channel.end_date is not None
        and channel.end_date < channel.start_date
    ):
        return "INVALID_EPOCH"

    return None


def extract_candidates(
    event,
    inventory,
    config,
    provider_name,
    metadata_path,
):
    candidates = []
    rejected = Counter()

    raw_channels = 0

    provider_priority = (
        config["providers"][provider_name]["priority"]
    )

    relative_path = metadata_path.relative_to(
        PROJECT_ROOT
    ).as_posix()

    for network in inventory:
        for station in network:
            for channel in station:
                raw_channels += 1

                reason = validate_channel(
                    channel,
                    config,
                    provider_name,
                )

                if reason is not None:
                    rejected[reason] += 1
                    continue

                location = channel.location_code or ""

                nslc = ".".join([
                    network.code,
                    station.code,
                    location,
                    channel.code,
                ])

                record = {
                    "event_id": event["event_id"],
                    "origin_time": event["origin_time"],
                    "event_latitude": float(
                        event["latitude"]
                    ),
                    "event_longitude": float(
                        event["longitude"]
                    ),
                    "event_depth_km": float(
                        event["depth_km"]
                    ),
                    "event_magnitude": float(
                        event["magnitude"]
                    ),
                    "provider": provider_name,
                    "provider_priority": provider_priority,
                    "network": network.code,
                    "station": station.code,
                    "location": location,
                    "channel": channel.code,
                    "nslc": nslc,
                    "latitude": float(channel.latitude),
                    "longitude": float(channel.longitude),
                    "elevation_m": optional_number(
                        channel.elevation
                    ),
                    "sensor_depth_m": optional_number(
                        channel.depth
                    ),
                    "sampling_rate_hz": float(
                        channel.sample_rate
                    ),
                    "azimuth": optional_number(
                        channel.azimuth
                    ),
                    "dip": optional_number(channel.dip),
                    "epoch_start": (
                        str(channel.start_date)
                        if channel.start_date is not None
                        else ""
                    ),
                    "epoch_end": (
                        str(channel.end_date)
                        if channel.end_date is not None
                        else ""
                    ),
                    "metadata_file": relative_path,
                }

                candidates.append(record)

    assert raw_channels == (
        len(candidates) + sum(rejected.values())
    )

    return candidates, rejected, raw_channels


def save_candidates(
    candidates,
    config,
    profile,
    limit,
):
    manifest_dir = (
        PROJECT_ROOT
        / config["dataset_root"]
        / "manifests"
    )

    manifest_dir.mkdir(
        parents=True,
        exist_ok=True,
    )

    suffix = (
        f"_limit{limit}"
        if limit is not None
        else ""
    )

    output_path = (
        manifest_dir
        / f"station_candidates_{profile.lower()}{suffix}.csv"
    )

    temp_path = output_path.with_suffix(".csv.tmp")

    with temp_path.open(
        "w",
        encoding="utf-8",
        newline="",
    ) as f:

        writer = csv.DictWriter(
            f,
            fieldnames=CANDIDATE_FIELDS,
        )

        writer.writeheader()
        writer.writerows(candidates)

    temp_path.replace(output_path)

    return output_path


def main():
    parser = argparse.ArgumentParser(
        description="Extract historical station candidates"
    )

    parser.add_argument(
        "--profile",
        choices=PROFILE_ORDER,
        default="PILOT",
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=None,
    )

    args = parser.parse_args()

    if args.limit is not None and args.limit <= 0:
        parser.error("--limit must be greater than zero")

    config = load_config()

    events = load_selected_events(
        config,
        args.profile,
    )

    if args.limit is not None:
        events = events[:args.limit]

    providers = [
        name
        for name, settings in config["providers"].items()
        if settings["enabled"]
    ]

    if not providers:
        raise RuntimeError("No enabled providers")

    all_candidates = []
    all_rejected = Counter()
    provider_counts = Counter()

    total_raw_channels = 0
    missing_cache = []
    confirmed_no_data = []
    loaded_files = 0

    print("=" * 60)
    print("HISTORICAL STATION CANDIDATES")
    print("=" * 60)

    print("Profile:", args.profile)
    print("Events:", len(events))
    print("Providers:", providers)

    for event in events:
        print("\nEvent:", event["event_id"])

        for provider_name in providers:
            query = build_station_query(
                event,
                config,
                provider_name,
            )

            cache_path = build_cache_path(
                event,
                config,
                provider_name,
                query,
            )

            if not cache_path.is_file():
                collection = config["collection"]

                cached_no_data = None

                if collection.get(
                    "negative_cache_enabled",
                    True,
                ):
                    cached_no_data = read_negative_cache(
                        cache_path,
                        event["event_id"],
                        provider_name,
                        collection.get(
                            "negative_cache_ttl_seconds",
                            86400,
                        ),
                    )

                if cached_no_data is not None:
                    confirmed_no_data.append(
                        (
                            event["event_id"],
                            provider_name,
                        )
                    )

                    print(
                        f"{provider_name}: "
                        f"CONFIRMED_NO_DATA"
                    )

                else:
                    missing_cache.append(
                        (
                            event["event_id"],
                            provider_name,
                        )
                    )

                    print(
                        f"{provider_name}: "
                        f"MISSING_CACHE"
                    )

                continue

            inventory = read_inventory(
                str(cache_path),
                format="STATIONXML",
            )

            candidates, rejected, raw_count = (
                extract_candidates(
                    event,
                    inventory,
                    config,
                    provider_name,
                    cache_path,
                )
            )

            loaded_files += 1
            total_raw_channels += raw_count

            all_candidates.extend(candidates)
            all_rejected.update(rejected)

            provider_counts[provider_name] += len(
                candidates
            )

            print(
                f"{provider_name} | "
                f"Raw channels: {raw_count} | "
                f"Accepted: {len(candidates)} | "
                f"Rejected: {sum(rejected.values())}"
            )

    all_candidates.sort(
        key=lambda r: (
            r["event_id"],
            r["provider_priority"],
            r["nslc"],
            r["epoch_start"],
            r["epoch_end"],
        )
    )

    rejected_count = sum(all_rejected.values())

    assert total_raw_channels == (
        len(all_candidates) + rejected_count
    )

    unique_nslc = {
        (r["event_id"], r["nslc"])
        for r in all_candidates
    }

    unique_stations = {
        (
            r["event_id"],
            r["network"],
            r["station"],
        )
        for r in all_candidates
    }

    sampling_rates = Counter(
        r["sampling_rate_hz"]
        for r in all_candidates
    )

    print("\n" + "=" * 60)
    print("CANDIDATE EXTRACTION SUMMARY")
    print("=" * 60)

    print("Metadata files loaded:", loaded_files)
    print("Missing cache files:", len(missing_cache))
    print(
        "Confirmed no-data providers:",
        len(confirmed_no_data),
    )

    events_with_candidates = {
        r["event_id"]
        for r in all_candidates
    }

    events_without_candidates = [
        e["event_id"]
        for e in events
        if e["event_id"] not in events_with_candidates
    ]

    print(
        "Events without candidates:",
        len(events_without_candidates),
    )

    for event_id in events_without_candidates:
        print(f"  {event_id}")
    print("Raw channel entries:", total_raw_channels)
    print("Accepted candidates:", len(all_candidates))
    print("Rejected candidates:", rejected_count)

    print(
        "Unique event-NSLC pairs:",
        len(unique_nslc),
    )

    print(
        "Unique event-station pairs:",
        len(unique_stations),
    )

    print("\nAccepted candidates by provider:")

    for provider_name in providers:
        print(
            f"  {provider_name}: "
            f"{provider_counts[provider_name]}"
        )

    print("\nSampling rate distribution:")

    for rate, count in sorted(sampling_rates.items()):
        print(f"  {rate:g} Hz: {count}")

    print("\nRejection reasons:")

    if all_rejected:
        for reason, count in sorted(
            all_rejected.items()
        ):
            print(f"  {reason}: {count}")
    else:
        print("  None")

    if missing_cache:
        print("\nMissing metadata:")

        for event_id, provider_name in missing_cache:
            print(f"  {event_id}: {provider_name}")

        print("Candidate extraction: INCOMPLETE")
        raise SystemExit(1)

    if not all_candidates:
        print("Candidate extraction: NO VALID CHANNELS")
        raise SystemExit(2)

    output_path = save_candidates(
        all_candidates,
        config,
        args.profile,
        args.limit,
    )

    print("\nChannel accounting: PASS")
    print("Manifest:", output_path)
    print("Candidate extraction: PASS")


if __name__ == "__main__":
    main()
