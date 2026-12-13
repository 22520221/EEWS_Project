import argparse
import csv
import json
import statistics
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path
from kafka import KafkaConsumer


# ==========================================
# CONFIGURATION
# ==========================================

BASE_DIR = Path(__file__).resolve().parents[1]

WORKLOAD_FILE = (
    BASE_DIR / "data_provider" / "config" / "workload.json"
)

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "seismic_raw"
CONSUMER_TIMEOUT = 180


def load_workload(workload_name):
    with open(WORKLOAD_FILE, "r", encoding="utf-8") as file:
        config = json.load(file)

    return config["workloads"][workload_name]["total_messages"]


def calculate_percentile(values, percentile):
    if not values:
        return 0

    sorted_values = sorted(values)
    index = round((percentile / 100) * (len(sorted_values) - 1))

    return sorted_values[index]


def save_results(workload_name, expected_messages,
                 received_count, missing_messages,
                 duplicate_count, duration, throughput,
                 latencies):

    results_dir = BASE_DIR / "experiments" / "results"
    results_dir.mkdir(parents=True, exist_ok=True)

    csv_file = results_dir / "consumer_results.csv"

    file_exists = csv_file.exists() and csv_file.stat().st_size > 0

    latency_avg = (
        statistics.mean(latencies) if latencies else ""
    )

    latency_min = min(latencies) if latencies else ""
    latency_max = max(latencies) if latencies else ""

    latency_p95 = (
        calculate_percentile(latencies, 95)
        if latencies else ""
    )

    loss_rate = (
        missing_messages / expected_messages * 100
        if expected_messages > 0 else 0
    )

    results = {
        "measurement_time": datetime.now(timezone.utc).isoformat(),
        "workload": workload_name,
        "expected_messages": expected_messages,
        "received_messages": received_count,
        "missing_messages": missing_messages,
        "duplicate_messages": duplicate_count,
        "duration_seconds": round(duration, 2),
        "throughput_msg_per_sec": round(throughput, 2),
        "latency_avg_ms": round(latency_avg, 2) if latency_avg != "" else "",
        "latency_min_ms": round(latency_min, 2) if latency_min != "" else "",
        "latency_max_ms": round(latency_max, 2) if latency_max != "" else "",
        "latency_p95_ms": round(latency_p95, 2) if latency_p95 != "" else "",
        "message_loss_rate_percent": round(loss_rate, 2)
    }

    fieldnames = list(results.keys())

    with open(csv_file, "a", newline="", encoding="utf-8-sig") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)

        if not file_exists:
            writer.writeheader()

        writer.writerow(results)

    print(f"\nDa luu ket qua vao: {csv_file}")



def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--workload",
        required=True,
        choices=["W1", "W2", "W3", "W4"]
    )

    args = parser.parse_args()

    workload_name = args.workload
    expected_messages = load_workload(workload_name)

    print("=" * 45)
    print("EEWS - CONSUMER PERFORMANCE MEASUREMENT")
    print("=" * 45)

    print(f"Workload: {workload_name}")
    print(f"Expected messages: {expected_messages}")

    # Unique group ID for each measurement run
    group_id = f"eews-measure-{workload_name}-{uuid.uuid4().hex[:8]}"

    consumer = KafkaConsumer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=group_id,
        auto_offset_reset="latest",
        enable_auto_commit=False,
        value_deserializer=lambda value: json.loads(
            value.decode("utf-8")
        )
    )

    consumer.subscribe([TOPIC])

    print("\nDang khoi tao Kafka Consumer...")

    # Wait for partition assignment
    assignment = set()
    assignment_deadline = time.monotonic() + 30

    while not assignment and time.monotonic() < assignment_deadline:
        consumer.poll(timeout_ms=1000)
        assignment = consumer.assignment()

    if not assignment:
        print("LOI: Consumer khong nhan duoc partition.")
        consumer.close()
        return

    # Ignore old messages before the experiment
    consumer.seek_to_end(*assignment)

    print("Consumer da san sang!")
    print("Hay chay Producer trong cua so PowerShell khac.")
    print("Dang cho message...\n")

    received_count = 0
    duplicate_count = 0

    event_ids = set()
    latencies = []

    first_received = None
    last_received = None

    start_wait = time.monotonic()

    try:
        while received_count < expected_messages:

            if time.monotonic() - start_wait > CONSUMER_TIMEOUT:
                print("\nHet thoi gian cho Consumer.")
                break

            records = consumer.poll(
                timeout_ms=1000,
                max_records=500
            )

            for _, messages in records.items():
                for message in messages:

                    receive_time = datetime.now(timezone.utc)
                    receive_monotonic = time.monotonic()

                    received_count += 1

                    if first_received is None:
                        first_received = receive_monotonic

                    last_received = receive_monotonic

                    data = message.value

                    event_id = data.get("event_id")

                    if event_id:
                        if event_id in event_ids:
                            duplicate_count += 1
                        else:
                            event_ids.add(event_id)

                    # Calculate end-to-end latency
                    timestamp = data.get("timestamp")

                    if timestamp:
                        try:
                            event_time = datetime.fromisoformat(
                                timestamp.replace("Z", "+00:00")
                            )

                            latency_ms = (
                                receive_time - event_time
                            ).total_seconds() * 1000

                            latencies.append(latency_ms)

                        except (ValueError, TypeError):
                            pass

                    if received_count % 1000 == 0:
                        print(
                            f"Da nhan: {received_count}/{expected_messages}"
                        )

    except KeyboardInterrupt:
        print("\nConsumer bi dung boi nguoi dung.")

    finally:
        consumer.close()

    # ==========================================
    # RESULTS
    # ==========================================

    missing_messages = max(
        expected_messages - received_count,
        0
    )

    if first_received is not None and last_received is not None:
        duration = last_received - first_received
    else:
        duration = 0

    throughput = (
        received_count / duration
        if duration > 0 else 0
    )

    print("\n" + "=" * 45)
    print("KET QUA DO LUONG CONSUMER")
    print("=" * 45)

    print(f"Workload: {workload_name}")
    print(f"Message du kien: {expected_messages}")
    print(f"Message nhan duoc: {received_count}")
    print(f"Message thieu: {missing_messages}")
    print(f"Message trung lap: {duplicate_count}")

    print(f"Thoi gian nhan: {duration:.2f} giay")
    print(f"Throughput Consumer: {throughput:.2f} msg/s")

    if latencies:
        print(f"Latency trung binh: {statistics.mean(latencies):.2f} ms")
        print(f"Latency nho nhat: {min(latencies):.2f} ms")
        print(f"Latency lon nhat: {max(latencies):.2f} ms")
        print(
            f"Latency P95: "
            f"{calculate_percentile(latencies, 95):.2f} ms"
        )
    else:
        print("Khong co du lieu latency hop le.")

    loss_rate = (
        missing_messages / expected_messages * 100
        if expected_messages > 0 else 0
    )

    print(f"Message loss rate: {loss_rate:.2f}%")

    print("=" * 45)

    save_results(
        workload_name=workload_name,
        expected_messages=expected_messages,
        received_count=received_count,
        missing_messages=missing_messages,
        duplicate_count=duplicate_count,
        duration=duration,
        throughput=throughput,
        latencies=latencies
    )


if __name__ == "__main__":
    main()
