
import argparse
import csv
import hashlib
import json
import math
import time

from collections import defaultdict, Counter
from datetime import datetime, timezone
from functools import lru_cache
from io import BytesIO

from obspy import UTCDateTime, read, read_inventory
from obspy.clients.fdsn import Client

from historical_event_selector import (
    PROJECT_ROOT,
    PROFILE_ORDER,
    load_config,
)

from disk_space_guard import (
    ensure_disk_space,
    InsufficientDiskSpaceError,
)

from fdsn_error_policy import (
    classify_fdsn_error,
    calculate_retry_delay,
)

from station_negative_cache import (
    read_negative_cache,
    save_negative_cache,
    clear_negative_cache,
)

@lru_cache(maxsize=8)
def load_inventory(path):
    return read_inventory(path)


def validate_metadata(row, metadata_file):
    inventory = load_inventory(str(
        PROJECT_ROOT / metadata_file
    ))

    start = UTCDateTime(row["waveform_start"])
    end = UTCDateTime(row["waveform_end"])

    def covers(obj):
        return (
            (obj.start_date is None or obj.start_date <= start)
            and
            (obj.end_date is None or obj.end_date >= end)
        )

    for network in inventory:
        if network.code != row["network"]:
            continue

        if not covers(network):
            continue

        for station in network:
            if station.code != row["station"]:
                continue

            if not covers(station):
                continue

            for channel in station:
                if (
                    channel.code == row["channel"]
                    and channel.location_code == row["location"]
                    and covers(channel)
                    and math.isclose(
                        channel.sample_rate,
                        float(row["sampling_rate_hz"]),
                    )
                ):
                    return

    raise ValueError("Metadata epoch does not cover request")


def validate_waveform(stream, row):
    if not stream:
        raise ValueError("Empty waveform")

    if any(tr.id != row["nslc"] for tr in stream):
        raise ValueError("Unexpected NSLC")

    if stream.get_gaps():
        raise ValueError("Waveform contains gaps or overlaps")

    stream.merge(method=0)

    if len(stream) != 1:
        raise ValueError("Expected one continuous trace")

    trace = stream[0]

    rate = float(row["sampling_rate_hz"])
    expected = int(row["expected_samples"])

    start = UTCDateTime(row["waveform_start"])
    end = UTCDateTime(row["waveform_end"])

    if not math.isclose(
        trace.stats.sampling_rate,
        rate,
    ):
        raise ValueError("Sampling rate mismatch")

    # Select samples in the half-open interval [start, end).
    offset = (
        start - trace.stats.starttime
    ) * rate

    first = max(
        0,
        math.ceil(offset - 0.0001),
    )

    actual_start = trace.stats.starttime + first / rate

    trace = trace.copy()
    trace.data = trace.data[first:first + expected].copy()
    trace.stats.starttime = actual_start

    if trace.stats.npts != expected:
        raise ValueError("Sample count mismatch")

    tolerance = 0.0001 / rate

    if not (
        start - tolerance
        <= trace.stats.starttime
        < start + 1 / rate + tolerance
    ):
        raise ValueError("Incomplete waveform start")

    if not (
        end - 1 / rate - tolerance
        <= trace.stats.endtime
        < end + tolerance
    ):
        raise ValueError("Incomplete waveform end")

    return trace


def collect(row, config, clients):
    settings = config["collection"]

    path = PROJECT_ROOT / row["waveform_file"]
    receipt = path.with_suffix(".json")

    reserve = settings["minimum_free_disk_gib"]

    # Resume only when waveform and provenance are valid.
    if settings["resume_enabled"] and path.is_file():
        try:
            info = json.loads(
                receipt.read_text(encoding="utf-8")
            )

            if info["request_id"] != row["request_id"]:
                raise ValueError("Request ID mismatch")

            digest = hashlib.sha256(
                path.read_bytes()
            ).hexdigest()

            if digest != info["sha256"]:
                raise ValueError("Checksum mismatch")

            validate_waveform(read(str(path)), row)

            return "CACHE_HIT", info["provider"], ""

        except (OSError, ValueError, KeyError):
            print("Invalid cache; downloading again")

    sources = [{
        "provider": row["provider"],
        "metadata_file": row["metadata_file"],
    }]

    sources.extend(
        json.loads(row["fallback_providers"])
    )

    last_error = ""

    for source in sources:
        provider = source["provider"]

        negative_key = path.with_name(
            f"{path.stem}.{provider}.mseed"
        )

        negative_enabled = settings.get(
            "negative_cache_enabled", True
        )

        negative_ttl = settings.get(
            "negative_cache_ttl_seconds", 86400
        )

        if negative_enabled and settings["resume_enabled"]:
            cached = read_negative_cache(
                negative_key,
                row["event_id"],
                provider,
                negative_ttl,
            )

            if cached is not None:
                last_error = cached["reason"]
                print(provider, "NO_DATA_CACHED")
                continue

        try:
            validate_metadata(
                row,
                source["metadata_file"],
            )
        except Exception as exc:
            last_error = str(exc)
            print("Metadata rejected:", last_error)
            continue

        max_attempts = 1 + settings["max_retries"]

        for attempt in range(1, max_attempts + 1):
            ensure_disk_space(
                path.parent,
                reserve,
                required_bytes=(
                    int(row["expected_samples"]) * 8
                    + 65536
                ),
            )

            try:
                if provider not in clients:
                    clients[provider] = Client(
                        config["providers"][provider]["client"],
                        timeout=settings["timeout_seconds"],
                    )

                time.sleep(
                    settings["request_interval_seconds"]
                )

                stream = clients[provider].get_waveforms(
                    network=row["network"],
                    station=row["station"],
                    location=row["location"],
                    channel=row["channel"],
                    starttime=UTCDateTime(
                        row["waveform_start"]
                    ),
                    endtime=UTCDateTime(
                        row["waveform_end"]
                    ),
                )

                trace = validate_waveform(stream, row)

                with BytesIO() as buffer:
                    trace.write(buffer, format="MSEED")
                    payload = buffer.getvalue()

                info = {
                    "request_id": row["request_id"],
                    "event_id": row["event_id"],
                    "nslc": row["nslc"],
                    "provider": provider,
                    "metadata_file": source["metadata_file"],
                    "samples": trace.stats.npts,
                    "sampling_rate_hz": trace.stats.sampling_rate,
                    "actual_start": str(trace.stats.starttime),
                    "actual_end": str(trace.stats.endtime),
                    "size_bytes": len(payload),
                    "sha256": hashlib.sha256(payload).hexdigest(),
                    "downloaded_at": datetime.now(
                        timezone.utc
                    ).isoformat(),
                }

                receipt_bytes = json.dumps(
                    info, indent=2
                ).encode("utf-8")

                ensure_disk_space(
                    path.parent,
                    reserve,
                    required_bytes=(
                        len(payload) + len(receipt_bytes)
                    ),
                )

                path.parent.mkdir(
                    parents=True,
                    exist_ok=True,
                )

                temp = path.with_suffix(".mseed.tmp")
                temp_receipt = receipt.with_suffix(".json.tmp")

                try:
                    temp.write_bytes(payload)

                    validate_waveform(
                        read(str(temp), format="MSEED"),
                        row,
                    )

                    temp_receipt.write_bytes(receipt_bytes)

                    temp.replace(path)
                    temp_receipt.replace(receipt)

                finally:
                    temp.unlink(missing_ok=True)
                    temp_receipt.unlink(missing_ok=True)

                clear_negative_cache(negative_key)

                return "DOWNLOADED", provider, ""

            except InsufficientDiskSpaceError:
                raise

            except Exception as exc:
                last_error = (
                    f"{type(exc).__name__}: {exc}"
                )

                category = classify_fdsn_error(exc)

                if category == "NO_DATA" and negative_enabled:
                    ensure_disk_space(
                        path.parent,
                        reserve,
                        required_bytes=65536,
                    )

                    save_negative_cache(
                        negative_key,
                        row["event_id"],
                        provider,
                        last_error,
                        negative_ttl,
                    )

                print(
                    f"{provider} attempt {attempt}:",
                    category,
                    last_error,
                )

                if (
                    category != "RETRYABLE"
                    or attempt >= max_attempts
                ):
                    break

                time.sleep(calculate_retry_delay(
                    attempt,
                    settings["retry_delay_seconds"],
                    exc,
                ))

    return "FAILED", "", last_error


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--profile",
        choices=PROFILE_ORDER,
        default="PILOT",
    )

    parser.add_argument(
        "--limit-events",
        type=int,
    )

    args = parser.parse_args()
    config = load_config()

    root = PROJECT_ROOT / config["dataset_root"]
    profile = args.profile.lower()

    manifest = (
        root / "manifests"
        / f"collection_manifest_{profile}.csv"
    )

    log_path = (
        root / "logs"
        / f"waveform_collection_{profile}.csv"
    )

    target = config["profiles"][
        args.profile
    ]["stations_per_event"]

    with manifest.open(
        encoding="utf-8", newline=""
    ) as file:
        rows = list(csv.DictReader(file))

    groups = defaultdict(list)

    for row in rows:
        groups[row["event_id"]].append(row)

    events = list(groups.items())

    if args.limit_events is not None:
        if args.limit_events < 1:
            parser.error("--limit-events must be positive")

        events = events[:args.limit_events]

    if not events:
        raise SystemExit("Empty collection manifest")

    clients = {}
    counts = Counter()
    completed_events = 0

    fields = [
        "timestamp",
        "event_id",
        "request_id",
        "nslc",
        "selection_role",
        "provider",
        "status",
        "elapsed_seconds",
        "error",
    ]

    log_path.parent.mkdir(
        parents=True, exist_ok=True
    )

    for event_id, candidates in events:
        success = 0

        candidates.sort(
            key=lambda r: int(r["selection_rank"])
        )

        print("\nEvent:", event_id)

        for row in candidates:
            if success >= target:
                break

            started = time.perf_counter()

            try:
                status, provider, error = collect(
                    row, config, clients
                )

            except InsufficientDiskSpaceError as exc:
                print("DISK_SPACE_LOW:", exc)
                raise SystemExit(3)

            counts[status] += 1

            if status in ("DOWNLOADED", "CACHE_HIT"):
                success += 1

            record = {
                "timestamp": datetime.now(
                    timezone.utc
                ).isoformat(),
                "event_id": event_id,
                "request_id": row["request_id"],
                "nslc": row["nslc"],
                "selection_role": row["selection_role"],
                "provider": provider,
                "status": status,
                "elapsed_seconds": round(
                    time.perf_counter() - started, 4
                ),
                "error": error,
            }

            header = (
                not log_path.exists()
                or log_path.stat().st_size == 0
            )

            with log_path.open(
                "a", encoding="utf-8", newline=""
            ) as file:
                writer = csv.DictWriter(
                    file, fieldnames=fields
                )

                if header:
                    writer.writeheader()

                writer.writerow(record)

            print(
                row["nslc"],
                row["selection_role"],
                status,
                f"| Success: {success}/{target}",
            )

        if success >= target:
            completed_events += 1

        print(
            "Event result:",
            f"{success}/{target}",
        )

    print("\nWAVEFORM COLLECTION SUMMARY")
    print("Events processed:", len(events))
    print("Completed events:", completed_events)
    print("Target waveforms:", len(events) * target)
    print("Downloaded:", counts["DOWNLOADED"])
    print("Cache hits:", counts["CACHE_HIT"])
    print("Failed requests:", counts["FAILED"])

    if completed_events != len(events):
        print("Waveform collection: PARTIAL")
        raise SystemExit(1)

    print("Waveform collection: PASS")


if __name__ == "__main__":
    main()
