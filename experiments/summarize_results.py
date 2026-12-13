import csv
import statistics
from collections import defaultdict
from pathlib import Path


# Thu muc ket qua
BASE_DIR = Path(__file__).resolve().parent
RESULTS_DIR = BASE_DIR / "results"

INPUT_FILE = RESULTS_DIR / "consumer_results.csv"
OUTPUT_FILE = RESULTS_DIR / "workload_summary.csv"

REPEAT_COUNT = 3

WORKLOADS = ["W1", "W2", "W3", "W4"]


def to_float(value):
    """Chuyen gia tri CSV sang so thuc."""
    return float(value) if value not in ("", None) else 0.0


def average(values):
    return statistics.mean(values) if values else 0.0


def std_deviation(values):
    return statistics.stdev(values) if len(values) >= 2 else 0.0


def main():
    if not INPUT_FILE.exists():
        print(f"Khong tim thay file: {INPUT_FILE}")
        return

    # Doc du lieu goc
    grouped_results = defaultdict(list)

    with open(INPUT_FILE, "r", newline="", encoding="utf-8-sig") as file:
        reader = csv.DictReader(file)

        for row in reader:
            workload = row["workload"]
            grouped_results[workload].append(row)

    summary_rows = []

    for workload in WORKLOADS:
        all_runs = grouped_results.get(workload, [])

        if len(all_runs) < REPEAT_COUNT:
            print(
                f"Can it nhat {REPEAT_COUNT} lan do cho {workload}, "
                f"hien co {len(all_runs)} lan."
            )
            return

        # Lay 3 lan gan nhat, bo qua lan kiem tra CSV ban dau neu co
        selected_runs = all_runs[-REPEAT_COUNT:]

        throughput_values = [
            to_float(row["throughput_msg_per_sec"])
            for row in selected_runs
        ]

        latency_avg_values = [
            to_float(row["latency_avg_ms"])
            for row in selected_runs
        ]

        latency_p95_values = [
            to_float(row["latency_p95_ms"])
            for row in selected_runs
        ]

        loss_values = [
            to_float(row["message_loss_rate_percent"])
            for row in selected_runs
        ]

        summary = {
            "workload": workload,
            "run_count": len(selected_runs),
            "expected_messages_per_run": selected_runs[-1]["expected_messages"],
            "received_messages_avg": round(
                average([
                    to_float(row["received_messages"])
                    for row in selected_runs
                ]), 2
            ),
            "throughput_avg_msg_per_sec": round(
                average(throughput_values), 2
            ),
            "throughput_stddev": round(
                std_deviation(throughput_values), 2
            ),
            "latency_avg_ms": round(
                average(latency_avg_values), 2
            ),
            "latency_stddev_ms": round(
                std_deviation(latency_avg_values), 2
            ),
            "latency_p95_avg_ms": round(
                average(latency_p95_values), 2
            ),
            "latency_p95_stddev_ms": round(
                std_deviation(latency_p95_values), 2
            ),
            "message_loss_rate_avg_percent": round(
                average(loss_values), 2
            )
        }

        summary_rows.append(summary)

    # Ghi file tong hop
    fieldnames = list(summary_rows[0].keys())

    with open(OUTPUT_FILE, "w", newline="", encoding="utf-8-sig") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(summary_rows)

    print("=" * 55)
    print("EEWS - WORKLOAD SUMMARY")
    print("=" * 55)

    for row in summary_rows:
        print(f"\nWorkload: {row['workload']}")
        print(f"So lan do: {row['run_count']}")
        print(
            f"Throughput trung binh: "
            f"{row['throughput_avg_msg_per_sec']} msg/s"
        )
        print(
            f"Throughput do lech chuan: "
            f"{row['throughput_stddev']} msg/s"
        )
        print(f"Latency trung binh: {row['latency_avg_ms']} ms")
        print(f"Latency P95 trung binh: {row['latency_p95_avg_ms']} ms")
        print(
            f"Message loss rate: "
            f"{row['message_loss_rate_avg_percent']}%"
        )

    print("\n" + "=" * 55)
    print(f"Da luu file tong hop: {OUTPUT_FILE}")
    print("=" * 55)


if __name__ == "__main__":
    main()