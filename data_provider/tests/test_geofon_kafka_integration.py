
import json
import math
import sys
import time

from pathlib import Path

import numpy as np

from obspy import read


# ==========================================
# PROJECT CONFIGURATION
# ==========================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(PROJECT_ROOT))

from data_provider.waveform_buffer import WaveformBuffer

from data_provider.geofon_message_builder import (
    GEOFONMessageBuilder
)

from data_provider.geofon_kafka_publisher import (
    GEOFONKafkaPublisher
)


BOOTSTRAP_SERVERS = "localhost:9092"

TOPIC_NAME = "seismic_raw_geofon_test"

WINDOW_SECONDS = 10

EXPECTED_MESSAGES = 33

EXPECTED_SAMPLES = 6600

EXPECTED_REMAINING_SAMPLES = 38


MSEED_FILE = (
    PROJECT_ROOT
    / "data_provider"
    / "data"
    / "geofon"
    / "GE_MORC_BHZ_20261215_121148.mseed"
)


PACKET_SIZES = [
    446, 427, 421, 435, 448,
    465, 454, 451, 445, 442,
    440, 452, 430, 434, 448
]


# ==========================================
# LOAD GEOFON DATA
# ==========================================

def load_geofon_trace():

    stream = read(str(MSEED_FILE))

    if len(stream) != 1:

        raise ValueError(
            "Expected exactly one trace"
        )

    if stream.get_gaps():

        raise ValueError(
            "MiniSEED contains gaps or overlaps"
        )

    trace = stream[0]

    if trace.stats.npts != 6638:

        raise ValueError(
            "Unexpected sample count"
        )

    if trace.stats.sampling_rate != 20:

        raise ValueError(
            "Unexpected sampling rate"
        )

    if sum(PACKET_SIZES) != trace.stats.npts:

        raise ValueError(
            "Packet size mismatch"
        )

    return trace


# ==========================================
# CALCULATE ACK STATISTICS
# ==========================================

def calculate_ack_statistics(ack_times):

    if not ack_times:

        return {}

    return {

        "count": len(ack_times),

        "min_ms": round(
            min(ack_times), 4
        ),

        "average_ms": round(
            float(np.mean(ack_times)), 4
        ),

        "median_ms": round(
            float(np.median(ack_times)), 4
        ),

        "p95_ms": round(
            float(np.percentile(ack_times, 95)), 4
        ),

        "p99_ms": round(
            float(np.percentile(ack_times, 99)), 4
        ),

        "max_ms": round(
            max(ack_times), 4
        )
    }


# ==========================================
# MAIN INTEGRATION TEST
# ==========================================

def main():

    print("=" * 60)

    print("GEOFON KAFKA INTEGRATION TEST")

    print("=" * 60)

    trace = load_geofon_trace()

    buffer = WaveformBuffer(
        sampling_rate=trace.stats.sampling_rate,
        window_seconds=WINDOW_SECONDS
    )

    builder = GEOFONMessageBuilder()

    publisher = GEOFONKafkaPublisher(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        topic=TOPIC_NAME
    )

    ack_times = []

    event_ids = set()

    ack_locations = set()

    generated_messages = 0

    generated_samples = 0

    processed_packets = 0

    offset = 0

    print("Run ID:", builder.run_id)

    print("Input file:", MSEED_FILE.name)

    print("Trace ID:", trace.id)

    print("Sampling rate:", trace.stats.sampling_rate)

    print("Total samples:", trace.stats.npts)

    print("Expected packets:", len(PACKET_SIZES))

    print("Expected messages:", EXPECTED_MESSAGES)

    print("Ingestion mode: replay")

    print("Topic:", TOPIC_NAME)

    print()

    start_time = None

    elapsed = 0.0

    try:

        publisher.connect()

        start_time = time.perf_counter()

        for packet_index, packet_size in enumerate(
            PACKET_SIZES,
            start=1
        ):

            packet_samples = trace.data[
                offset:offset + packet_size
            ]

            packet_start_time = (
                trace.stats.starttime
                + offset / trace.stats.sampling_rate
            )

            windows = buffer.append(
                packet_samples,
                packet_start_time
            )

            processed_packets += 1

            offset += packet_size

            print(
                f"\nPACKET {packet_index:02d} | "
                f"Samples: {packet_size} | "
                f"Windows: {len(windows)} | "
                f"Remaining: {buffer.remaining_samples}"
            )

            for window in windows:

                message = builder.build(
                    window=window,
                    network=trace.stats.network,
                    station=trace.stats.station,
                    location=trace.stats.location,
                    channel=trace.stats.channel
                )

                # This is recorded data, not live
                # SeedLink data.

                message["ingestion_mode"] = "replay"

                message["source_file"] = (
                    MSEED_FILE.name
                )

                event_id = message["event_id"]

                if event_id in event_ids:

                    raise RuntimeError(
                        f"Duplicate Event ID: {event_id}"
                    )

                event_ids.add(event_id)

                generated_messages += 1

                generated_samples += (
                    message["sample_count"]
                )

                result = publisher.publish(
                    message
                )

                ack_location = (
                    result["topic"],
                    result["partition"],
                    result["offset"]
                )

                if ack_location in ack_locations:

                    raise RuntimeError(
                        "Duplicate Kafka ACK location"
                    )

                ack_locations.add(
                    ack_location
                )

                ack_time = result["ack_time_ms"]

                if (
                    not math.isfinite(ack_time)
                    or ack_time < 0
                ):

                    raise RuntimeError(
                        "Invalid ACK time"
                    )

                ack_times.append(
                    ack_time
                )

        elapsed = (
            time.perf_counter() - start_time
        )

    finally:

        publisher.close()

    # ======================================
    # COLLECT STATISTICS
    # ======================================

    buffer_stats = buffer.get_statistics()

    publisher_stats = publisher.get_statistics()

    ack_stats = calculate_ack_statistics(
        ack_times
    )

    print("\n--- WAVEFORM BUFFER STATISTICS ---")

    print(
        json.dumps(
            buffer_stats,
            indent=4
        )
    )

    print("\n--- KAFKA PUBLISHER STATISTICS ---")

    print(
        json.dumps(
            publisher_stats,
            indent=4
        )
    )

    print("\n--- ACK LATENCY STATISTICS ---")

    print(
        json.dumps(
            ack_stats,
            indent=4
        )
    )

    # ======================================
    # VALIDATE RESULTS
    # ======================================

    checks = {

        "Packet count":
            processed_packets == 15,

        "Received samples":
            buffer_stats["received_samples"] == 6638,

        "Emitted samples":
            buffer_stats["emitted_samples"]
            == EXPECTED_SAMPLES,

        "Remaining samples":
            buffer_stats["remaining_samples"]
            == EXPECTED_REMAINING_SAMPLES,

        "Discarded samples":
            buffer_stats["discarded_samples"] == 0,

        "Gap count":
            buffer_stats["gap_count"] == 0,

        "Overlap count":
            buffer_stats["overlap_count"] == 0,

        "Generated messages":
            generated_messages == EXPECTED_MESSAGES,

        "Generated samples":
            generated_samples == EXPECTED_SAMPLES,

        "Unique Event IDs":
            len(event_ids) == EXPECTED_MESSAGES,

        "Attempted messages":
            publisher_stats["attempted_messages"]
            == EXPECTED_MESSAGES,

        "Successful messages":
            publisher_stats["successful_messages"]
            == EXPECTED_MESSAGES,

        "Failed messages":
            publisher_stats["failed_messages"] == 0,

        "ACK count":
            len(ack_times) == EXPECTED_MESSAGES,

        "Unique ACK locations":
            len(ack_locations) == EXPECTED_MESSAGES,

        "Single stream partition":
            len(
                publisher_stats["partition_distribution"]
            ) == 1,

        "Partition count balance":
            sum(
                publisher_stats[
                    "partition_distribution"
                ].values()
            ) == EXPECTED_MESSAGES,

        "Publisher healthy":
            not publisher_stats["faulted"],

        "Publisher closed":
            publisher_stats["closed"],

        "Sample balance":
            buffer_stats["received_samples"]
            == (
                buffer_stats["emitted_samples"]
                + buffer_stats["remaining_samples"]
                + buffer_stats["discarded_samples"]
            )
    }

    print("\n--- VALIDATION RESULTS ---")

    for name, passed in checks.items():

        print(
            f"{name}: "
            f"{'PASS' if passed else 'FAIL'}"
        )

    print("\n--- FINAL SUMMARY ---")

    print("Run ID:", builder.run_id)

    print("Processed packets:", processed_packets)

    print("Generated messages:", generated_messages)

    print("Generated samples:", generated_samples)

    print("Unique Event IDs:", len(event_ids))

    print("ACK count:", len(ack_times))

    print(
        "Processing and publishing duration:",
        round(elapsed, 4),
        "seconds"
    )

    if elapsed > 0:

        print(
            "Integration throughput:",
            round(
                generated_messages / elapsed,
                2
            ),
            "msg/s"
        )

    print(
        "Passed checks:",
        sum(checks.values()),
        "/",
        len(checks)
    )

    passed = all(checks.values())

    print(
        "\nFINAL RESULT:",
        "PASS" if passed else "FAIL"
    )

    return 0 if passed else 1


if __name__ == "__main__":

    try:

        raise SystemExit(main())

    except KeyboardInterrupt:

        print("\nTest interrupted")

        print("FINAL RESULT: FAIL")

        sys.exit(1)

    except Exception as error:

        print("\nERROR:", repr(error))

        print("FINAL RESULT: FAIL")

        sys.exit(1)
