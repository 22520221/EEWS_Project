
import argparse
import csv
import hashlib
import json
import time

from datetime import datetime, timezone
from pathlib import Path

from obspy import UTCDateTime, read_inventory
from obspy.clients.fdsn import Client

from historical_event_selector import (
    PROJECT_ROOT,
    PROFILE_ORDER,
    load_config,
)

from fdsn_error_policy import (
    classify_fdsn_error,
    calculate_retry_delay,
)

from station_negative_cache import (
    negative_cache_path,
    save_negative_cache,
    read_negative_cache,
    clear_negative_cache,
)

from io import BytesIO

from disk_space_guard import (
    InsufficientDiskSpaceError,
    ensure_disk_space,
)

DISCOVERY_FIELDS = [
    "timestamp",
    "event_id",
    "provider",
    "status",
    "attempts",
    "networks",
    "stations",
    "channels",
    "elapsed_seconds",
    "cache_file",
    "error",
]


def load_selected_events(config, profile):
    path = (
        PROJECT_ROOT
        / config["dataset_root"]
        / "manifests"
        / f"selected_events_{profile.lower()}.csv"
    )

    if not path.is_file():
        raise FileNotFoundError(path)

    with path.open(
        "r",
        encoding="utf-8",
        newline="",
    ) as f:
        events = list(csv.DictReader(f))

    expected = config["profiles"][profile]["events"]

    if len(events) != expected:
        raise ValueError(
            f"Manifest count mismatch: "
            f"expected={expected}, actual={len(events)}"
        )

    if len({e["event_id"] for e in events}) != expected:
        raise ValueError("Duplicate event IDs in manifest")

    return events


def build_station_query(event, config, provider_name):
    provider = config["providers"][provider_name]

    origin_time = UTCDateTime(event["origin_time"])

    pre_seconds = (
        config["travel_time"]["pre_arrival_seconds"]
    )

    return {
        "network": provider["network"],
        "station": "*",
        "location": "*",
        "channel": provider["channel"],
        "latitude": float(event["latitude"]),
        "longitude": float(event["longitude"]),
        "minradius": config["station_selection"][
            "minimum_radius_degrees"
        ],
        "maxradius": provider["max_radius_degrees"],
        "starttime": origin_time - pre_seconds,
        "endtime": origin_time + 1800,
        "level": "channel",
    }


def build_cache_path(
    event,
    config,
    provider_name,
    query,
):
    cache_dir = (
        PROJECT_ROOT
        / config["dataset_root"]
        / "metadata"
        / "station_cache"
        / provider_name
    )

    cache_dir.mkdir(parents=True, exist_ok=True)

    fingerprint_data = {
        "client": config["providers"][provider_name]["client"],
        "query": query,
    }

    serialized = json.dumps(
        fingerprint_data,
        sort_keys=True,
        default=str,
    )

    fingerprint = hashlib.sha256(
        serialized.encode("utf-8")
    ).hexdigest()[:16]

    return (
        cache_dir
        / f"{event['event_id']}_{fingerprint}.xml"
    )


def inventory_counts(inventory):
    if inventory is None:
        return 0, 0, 0

    networks = len(inventory.networks)

    stations = sum(
        len(network.stations)
        for network in inventory
    )

    channels = sum(
        len(station.channels)
        for network in inventory
        for station in network
    )

    return networks, stations, channels


def create_client(config, provider_name):
    provider = config["providers"][provider_name]

    client = Client(
        provider["client"],
        timeout=config["collection"]["timeout_seconds"],
    )

    if "station" not in client.services:
        raise RuntimeError(
            f"Station API unavailable: {provider_name}"
        )

    print(
        f"Connected {provider_name}: "
        f"{client.base_url}"
    )

    return client


def discover_inventory(
    event,
    config,
    provider_name,
    clients,
    refresh=False,
):
    started = time.perf_counter()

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

    inventory = None
    status = "FAILED"
    attempts = 0
    error = ""
    cached_no_data = None

    collection = config["collection"]

    minimum_free_gib = collection[
        "minimum_free_disk_gib"
    ]

    negative_enabled = collection.get(
        "negative_cache_enabled",
        True,
    )

    negative_ttl = collection.get(
        "negative_cache_ttl_seconds",
        86400,
    )

    negative_path = negative_cache_path(
        cache_path
    )
    
    use_cache = (
        config["collection"]["resume_enabled"]
        and not refresh
    )

    # Step 1: Check positive cache.
    if use_cache and cache_path.is_file():
        try:
            inventory = read_inventory(
                str(cache_path),
                format="STATIONXML",
            )

            if inventory_counts(inventory)[2] == 0:
                raise ValueError(
                    "Cache contains no channels"
                )

            status = "CACHE_HIT"

        except Exception as exc:
            inventory = None

            print(
                f"CACHE_INVALID: "
                f"{cache_path.name}: {exc}"
            )

    # Step 2: Check negative cache independently.
    if (
        inventory is None
        and use_cache
        and negative_enabled
    ):
        cached_no_data = read_negative_cache(
            cache_path,
            event["event_id"],
            provider_name,
            negative_ttl,
        )

        if cached_no_data is not None:
            status = "NO_DATA_CACHED"

            error = cached_no_data["reason"]

            print(
                f"NO_DATA_CACHED: "
                f"{negative_path.name}"
            )

    # Step 3: Request metadata only on cache miss.
    if (
        inventory is None
        and status != "NO_DATA_CACHED"
    ):
        # Initial request plus configured retries.
        max_attempts = 1 + collection["max_retries"]

        for attempt in range(1, max_attempts + 1):

            try:
                ensure_disk_space(
                    cache_path.parent,
                    minimum_free_gib,
                    required_bytes=1,
                )

                attempts = attempt

                if provider_name not in clients:
                    clients[provider_name] = create_client(
                        config,
                        provider_name,
                    )

                client = clients[provider_name]

                time.sleep(
                    collection["request_interval_seconds"]
                )

                result = client.get_stations(**query)

                if inventory_counts(result)[2] == 0:
                    status = "NO_DATA"
                    error = "Inventory contains no channels"
                    break

                
                # Serialize metadata in memory first
                # to determine its exact file size.
                with BytesIO() as buffer:
                    result.write(
                        buffer,
                        format="STATIONXML",
                    )

                    xml_bytes = buffer.getvalue()

                ensure_disk_space(
                    cache_path.parent,
                    minimum_free_gib,
                    required_bytes=len(xml_bytes),
                )

                temp_path = cache_path.with_suffix(
                    ".xml.tmp"
                )

                try:
                    temp_path.write_bytes(xml_bytes)

                    verified = read_inventory(
                        str(temp_path),
                        format="STATIONXML",
                    )

                    if inventory_counts(verified) != (
                        inventory_counts(result)
                    ):
                        raise ValueError(
                            "StationXML round-trip "
                            "count mismatch"
                        )

                    temp_path.replace(cache_path)

                finally:
                    temp_path.unlink(missing_ok=True)


                inventory = verified
                status = "DOWNLOADED"
                error = ""

                break

            
            except InsufficientDiskSpaceError as exc:
                status = "DISK_SPACE_LOW"
                error = str(exc)

                print(f"DISK_SPACE_LOW: {error}")
                break

            except Exception as exc:
                category = classify_fdsn_error(exc)

                error = (
                    f"{type(exc).__name__}: {exc}"
                )

                if category == "NO_DATA":
                    status = "NO_DATA"

                    print(f"NO_DATA: {error}")
                    break

                status = "FAILED"

                print(
                    f"Attempt {attempt}/{max_attempts} "
                    f"failed [{category}]: {error}"
                )

                if category != "RETRYABLE":
                    print(
                        "Retry skipped: "
                        "non-retryable error"
                    )
                    break

                if attempt >= max_attempts:
                    print("Retry limit reached")
                    break

                delay = calculate_retry_delay(
                    attempt,
                    collection["retry_delay_seconds"],
                    exc,
                )

                print(f"Retry in {delay}s")
                time.sleep(delay)

    try:
        if status == "NO_DATA":
            if negative_enabled:
                ensure_disk_space(
                    cache_path.parent,
                    minimum_free_gib,
                    required_bytes=65536,
                )

                save_negative_cache(
                    cache_path,
                    event["event_id"],
                    provider_name,
                    error,
                    negative_ttl,
                )
            else:
                clear_negative_cache(cache_path)

            # A confirmed NO_DATA response replaces
            # the previous positive cache.
            cache_path.unlink(missing_ok=True)

        elif status == "DOWNLOADED":
            clear_negative_cache(cache_path)

    
    except InsufficientDiskSpaceError as exc:
        status = "DISK_SPACE_LOW"
        inventory = None
        error = str(exc)

        print(f"DISK_SPACE_LOW: {error}")

    except (OSError, ValueError) as exc:
        status = "FAILED"
        inventory = None

        error = (
            f"Cache update failed: {exc}"
        )

        print(error)


    networks, stations, channels = inventory_counts(
        inventory
    )

    elapsed = time.perf_counter() - started

    record = {
        "timestamp": datetime.now(
            timezone.utc
        ).isoformat(),
        "event_id": event["event_id"],
        "provider": provider_name,
        "status": status,
        "attempts": attempts,
        "networks": networks,
        "stations": stations,
        "channels": channels,
        "elapsed_seconds": round(elapsed, 4),
                "cache_file": (
            cache_path.relative_to(
                PROJECT_ROOT
            ).as_posix()
            if inventory is not None
            else (
                negative_path.relative_to(
                    PROJECT_ROOT
                ).as_posix()
                if status in [
                    "NO_DATA",
                    "NO_DATA_CACHED",
                ]
                and negative_path.is_file()
                else ""
            )
        ),
        "error": error,
    }

    return inventory, record


def append_discovery_log(config, record):
    log_dir = (
        PROJECT_ROOT
        / config["dataset_root"]
        / "logs"
    )

    log_dir.mkdir(parents=True, exist_ok=True)

    log_path = log_dir / "station_discovery.csv"

    write_header = (
        not log_path.exists()
        or log_path.stat().st_size == 0
    )

    with log_path.open(
        "a",
        encoding="utf-8",
        newline="",
    ) as f:

        writer = csv.DictWriter(
            f,
            fieldnames=DISCOVERY_FIELDS,
        )

        if write_header:
            writer.writeheader()

        writer.writerow(record)


def main():
    parser = argparse.ArgumentParser(
        description="Discover historical seismic stations"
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

    parser.add_argument(
        "--provider",
        choices=["all", "geofon", "earthscope"],
        default="all",
    )

    parser.add_argument(
        "--refresh",
        action="store_true",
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
        and args.provider in ["all", name]
    ]

    if not providers:
        raise RuntimeError("No enabled providers selected")

    clients = {}
    records = []

    print("=" * 60)
    print("HISTORICAL STATION DISCOVERY")
    print("=" * 60)

    print(f"Profile: {args.profile}")
    print(f"Events: {len(events)}")
    print(f"Providers: {providers}")
    print(f"Planned queries: {len(events) * len(providers)}")

    for index, event in enumerate(events, start=1):
        print("\n" + "-" * 60)

        print(
            f"Event {index}/{len(events)}: "
            f"{event['event_id']} | "
            f"M{event['magnitude']}"
        )

        for provider_name in providers:
            print(f"\nProvider: {provider_name}")

            inventory, record = discover_inventory(
                event,
                config,
                provider_name,
                clients,
                refresh=args.refresh,
            )

            append_discovery_log(config, record)

            if record["status"] == "DISK_SPACE_LOW":
                print()
                print("=" * 60)
                print("COLLECTION STOPPED")
                print("=" * 60)
                print("Reason: Insufficient disk space")
                print("Event:", event["event_id"])
                print("Provider:", provider_name)
                print("Details:", record["error"])
                print("Existing cache files preserved.")
                print("Free disk space before resuming.")

                raise SystemExit(3)

            records.append(record)

            print(
                f"Status: {record['status']} | "
                f"Networks: {record['networks']} | "
                f"Stations: {record['stations']} | "
                f"Channels: {record['channels']} | "
                f"Elapsed: {record['elapsed_seconds']}s"
            )

        if record["error"]:
                print(f"Error: {record['error']}")

        if record["cache_file"]:
                print(f"Cache: {record['cache_file']}")

    print("\n" + "=" * 60)
    print("DISCOVERY SUMMARY")
    print("=" * 60)

    print("Events processed:", len(events))
    print("Provider queries:", len(records))

    for status in [
        "DOWNLOADED",
        "CACHE_HIT",
        "NO_DATA",
        "NO_DATA_CACHED",
        "FAILED",
    ]:
        count = sum(
            r["status"] == status
            for r in records
        )

        print(f"{status}: {count}")

    print(
        "Total station entries:",
        sum(r["stations"] for r in records),
    )

    print(
        "Total channel entries:",
        sum(r["channels"] for r in records),
    )

    if any(r["status"] == "FAILED" for r in records):
        print("Station discovery: FAILED")
        raise SystemExit(1)

    if not any(
        r["status"] in ["DOWNLOADED", "CACHE_HIT"]
        for r in records
    ):
        print("Station discovery: NO USABLE METADATA")
        raise SystemExit(2)

    print("Station discovery: PASS")


if __name__ == "__main__":
    main()
