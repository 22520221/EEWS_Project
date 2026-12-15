
import argparse
import csv
import json
import random
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer
from producer import generate_seismic_data


BASE_DIR = Path(__file__).resolve().parent

CONFIG_FILE = (
    BASE_DIR / "config" / "distributed_workload.json"
)

RESULTS_DIR = (
    BASE_DIR.parent
    / "experiments"
    / "distributed_results"
)

RESULTS_DIR.mkdir(parents=True, exist_ok=True)

RESULTS_FILE = RESULTS_DIR / "producer_results.csv"


def utc_now():
    return datetime.now(timezone.utc).isoformat(
        timespec="milliseconds"
    ).replace("+00:00", "Z")


def create_stations(count, seed):

    rng = random.Random(seed)

    return [
        {
            "station_id": f"STA{i:04d}",
            "latitude": round(
                rng.uniform(8.0, 23.0), 6
            ),
            "longitude": round(
                rng.uniform(102.0, 109.0), 6
            )
        }
        for i in range(1, count + 1)
    ]


def save_result(result):

    write_header = (
        not RESULTS_FILE.exists()
        or RESULTS_FILE.stat().st_size == 0
    )

    with open(
        RESULTS_FILE,
        "a",
        newline="",
        encoding="utf-8-sig"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(result.keys())
        )

        if write_header:
            writer.writeheader()

        writer.writerow(result)


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--workload",
        choices=["DS-W1", "DS-W2", "DS-W3"],
        required=True
    )

    parser.add_argument(
        "--topic",
        default="seismic_ingestion"
    )

    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9092"
    )

    parser.add_argument(
        "--mode",
        choices=["amplitude", "waveform"],
        default="amplitude"
    )

    parser.add_argument(
        "--seed",
        type=int,
        default=42
    )

    args = parser.parse_args()

    with open(CONFIG_FILE, encoding="utf-8") as file:
        config = json.load(file)

    workload = config["workloads"][args.workload]

    station_count = workload["station_count"]
    message_rate = workload["message_rate"]
    total_messages = workload["total_messages"]

    stations = create_stations(
        station_count,
        args.seed
    )

    run_id = uuid.uuid4().hex[:8].upper()

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(
            value,
            ensure_ascii=False,
            allow_nan=False
        ).encode("utf-8"),
        acks="all",
        retries=5,
        linger_ms=5
    )

    futures = []
    confirmed_stations = set()

    success = 0
    failed = 0

    print("\n===== DISTRIBUTED WORKLOAD =====")
    print(f"Run ID: {run_id}")
    print(f"Workload: {args.workload}")
    print(f"Topic: {args.topic}")
    print(f"Stations: {station_count}")
    print(f"Message rate: {message_rate} msg/s")
    print(f"Expected messages: {total_messages}")
    print(f"Mode: {args.mode}")
    print(f"Seed: {args.seed}")

    start_timestamp = utc_now()
    start = time.perf_counter()

    try:

        for i in range(total_messages):

            sequence = i + 1

            target_time = start + i / message_rate

            remaining = (
                target_time - time.perf_counter()
            )

            if remaining > 0:
                time.sleep(remaining)

            station = stations[i % station_count]

            message = generate_seismic_data(
                sequence,
                run_id,
                mode=args.mode,
                seed=args.seed
            )

            message.update(station)

            if args.mode == "amplitude":

                rng = random.Random(
                    args.seed + sequence
                )

                message["amplitude"] = round(
                    rng.uniform(0.01, 1.0),
                    4
                )

            try:

                future = producer.send(
                    args.topic,
                    key=station["station_id"],
                    value=message
                )

                futures.append(
                    (future, station["station_id"])
                )

            except Exception as error:

                failed += 1
                print(f"Send error: {error}")

            if sequence % 1000 == 0:

                print(
                    f"Submitted: "
                    f"{sequence}/{total_messages}",
                    flush=True
                )

        producer.flush()

        for future, station_id in futures:

            try:

                future.get(timeout=30)

                success += 1
                confirmed_stations.add(station_id)

            except Exception as error:

                failed += 1
                print(f"ACK error: {error}")

        elapsed = time.perf_counter() - start

        throughput = success / elapsed

        passed = (
            success == total_messages
            and failed == 0
            and len(confirmed_stations) == station_count
        )

        result = {
            "run_id": run_id,
            "workload": args.workload,
            "topic": args.topic,
            "mode": args.mode,
            "seed": args.seed,
            "expected_stations": station_count,
            "confirmed_stations": len(confirmed_stations),
            "target_rate": message_rate,
            "expected_messages": total_messages,
            "success_messages": success,
            "failed_messages": failed,
            "start_time": start_timestamp,
            "end_time": utc_now(),
            "duration_seconds": round(elapsed, 4),
            "throughput_msg_s": round(throughput, 4),
            "status": "PASS" if passed else "FAIL"
        }

        save_result(result)

        print("\n===== WORKLOAD SUMMARY =====")

        for key, value in result.items():
            print(f"{key}: {value}")

        print(f"\nResults saved: {RESULTS_FILE}")
        print(
            "TEST RESULT: "
            + ("PASS" if passed else "FAIL")
        )

        return 0 if passed else 1

    finally:

        producer.close()


if __name__ == "__main__":
    raise SystemExit(main())
