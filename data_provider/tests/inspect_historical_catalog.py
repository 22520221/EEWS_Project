
import sys
from collections import Counter
from pathlib import Path

from obspy import UTCDateTime, read_events


sys.path.insert(
    0,
    str(Path(__file__).resolve().parent.parent),
)

from historical_event_selector import (
    PROJECT_ROOT,
    load_config,
    extract_event_id,
)


def main():
    config = load_config()

    catalog_path = (
        PROJECT_ROOT
        / config["dataset_root"]
        / config["catalog"]["file"]
    )

    catalog = read_events(str(catalog_path))

    start_time = UTCDateTime(
        config["catalog"]["start_time"]
    )

    end_time = UTCDateTime(
        config["catalog"]["end_time"]
    )

    min_magnitude = config["catalog"]["minimum_magnitude"]

    event_types = Counter()
    exclusion_reasons = Counter()

    seen_ids = set()
    eligible_events = []
    excluded_events = []

    for event in catalog:
        event_id = extract_event_id(event)
        origin = event.preferred_origin()
        magnitude = event.preferred_magnitude()

        event_types[str(event.event_type)] += 1

        reason = None

        if origin is None or magnitude is None:
            reason = "MISSING_ORIGIN_OR_MAGNITUDE"

        elif event.event_type != "earthquake":
            reason = "NOT_EARTHQUAKE"

        elif any(
            value is None
            for value in [
                origin.time,
                origin.latitude,
                origin.longitude,
                origin.depth,
                magnitude.mag,
            ]
        ):
            reason = "MISSING_REQUIRED_METADATA"

        elif not start_time <= origin.time <= end_time:
            reason = "OUTSIDE_TIME_RANGE"

        elif magnitude.mag < min_magnitude:
            reason = "BELOW_MINIMUM_MAGNITUDE"

        elif event_id in seen_ids:
            reason = "DUPLICATE_EVENT_ID"

        if reason:
            exclusion_reasons[reason] += 1

            excluded_events.append({
                "event_id": event_id,
                "event_type": str(event.event_type),
                "origin_time": (
                    str(origin.time)
                    if origin is not None
                    else None
                ),
                "magnitude": (
                    magnitude.mag
                    if magnitude is not None
                    else None
                ),
                "reason": reason,
                "resource_id": str(event.resource_id),
            })

            continue

        seen_ids.add(event_id)
        eligible_events.append(event)

    print("=" * 60)
    print("CATALOG QUALITY INSPECTION")
    print("=" * 60)

    print("Total catalog events:", len(catalog))
    print("Eligible earthquakes:", len(eligible_events))
    print("Excluded events:", len(excluded_events))

    print("\nEvent type distribution:")

    for key, count in sorted(event_types.items()):
        print(f"  {key}: {count}")

    print("\nExclusion reasons:")

    for key, count in sorted(exclusion_reasons.items()):
        print(f"  {key}: {count}")

    print("\nExcluded event details:")

    for event in excluded_events:
        print("-" * 60)

        for key, value in event.items():
            print(f"{key}: {value}")

    distribution = Counter(
        int(event.preferred_magnitude().mag)
        for event in eligible_events
    )

    print("\nEligible magnitude distribution:")
    print(dict(sorted(distribution.items())))

    assert (
        len(eligible_events) + len(excluded_events)
        == len(catalog)
    )

    print("\nCatalog accounting: PASS")


if __name__ == "__main__":
    main()
