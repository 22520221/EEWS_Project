
import csv
from pathlib import Path
from datetime import datetime
from collections import defaultdict

# Xac dinh thu muc du an va thu muc ket qua
BASE_DIR = Path(__file__).resolve().parent.parent
RESULTS_DIR = BASE_DIR / "experiments" / "results"

TIMING_FILE = RESULTS_DIR / "workload_timing.csv"
OUTPUT_FILE = RESULTS_DIR / "resource_summary.csv"


def read_workload_timing():
    """Doc thoi gian bat dau va ket thuc cua cac workload."""
    workloads = []

    with open(TIMING_FILE, "r", newline="", encoding="utf-8-sig") as file:
        reader = csv.DictReader(file)

        for row in reader:
            workloads.append({
                "run_id": row["run_id"],
                "workload": row["workload"],
                "start_time": datetime.fromisoformat(row["start_time"]),
                "end_time": datetime.fromisoformat(row["end_time"]),
                "duration": float(row["duration_seconds"]),
                "expected": int(row["expected_messages"]),
                "success": int(row["success_messages"]),
                "failed": int(row["failed_messages"])
            })

    return workloads


def read_resource_monitor():
    """Doc tat ca file resource_monitor."""
    samples = []

    for file_path in RESULTS_DIR.glob("resource_monitor_*.csv"):
        with open(file_path, "r", newline="", encoding="utf-8-sig") as file:
            reader = csv.DictReader(file)

            for row in reader:
                samples.append({
                    "timestamp": datetime.fromisoformat(row["timestamp"]),
                    "container": row["container"],
                    "cpu": float(row["cpu_percent"]),
                    "memory": float(row["memory_used_mib"]),
                    "source_file": file_path.name
                })

    return samples


def summarize():
    if not TIMING_FILE.exists():
        print("Khong tim thay workload_timing.csv!")
        return

    workloads = read_workload_timing()
    samples = read_resource_monitor()

    if not samples:
        print("Khong tim thay du lieu Resource Monitor!")
        return

    results = []

    for workload in workloads:
        # Chi lay mau nam trong khoang workload dang chay
        matched = [
            sample for sample in samples
            if workload["start_time"] <= sample["timestamp"] <= workload["end_time"]
        ]

        # Tong hop rieng theo tung container
        containers = sorted(set(s["container"] for s in matched))

        if not containers:
            results.append({
                "run_id": workload["run_id"],
                "workload": workload["workload"],
                "container": "",
                "sample_count": 0,
                "cpu_avg_percent": "",
                "cpu_min_percent": "",
                "cpu_max_percent": "",
                "memory_avg_mib": "",
                "memory_min_mib": "",
                "memory_max_mib": "",
                "duration_seconds": workload["duration"],
                "expected_messages": workload["expected"],
                "success_messages": workload["success"],
                "failed_messages": workload["failed"],
                "monitor_files": ""
            })
            continue

        for container in containers:
            container_samples = [
                s for s in matched if s["container"] == container
            ]

            cpu_values = [s["cpu"] for s in container_samples]
            memory_values = [s["memory"] for s in container_samples]

            results.append({
                "run_id": workload["run_id"],
                "workload": workload["workload"],
                "container": container,
                "sample_count": len(container_samples),
                "cpu_avg_percent": round(sum(cpu_values) / len(cpu_values), 2),
                "cpu_min_percent": round(min(cpu_values), 2),
                "cpu_max_percent": round(max(cpu_values), 2),
                "memory_avg_mib": round(sum(memory_values) / len(memory_values), 2),
                "memory_min_mib": round(min(memory_values), 2),
                "memory_max_mib": round(max(memory_values), 2),
                "duration_seconds": workload["duration"],
                "expected_messages": workload["expected"],
                "success_messages": workload["success"],
                "failed_messages": workload["failed"],
                "monitor_files": ";".join(
                    sorted(set(s["source_file"] for s in container_samples))
                )
            })

    fieldnames = [
        "run_id",
        "workload",
        "container",
        "sample_count",
        "cpu_avg_percent",
        "cpu_min_percent",
        "cpu_max_percent",
        "memory_avg_mib",
        "memory_min_mib",
        "memory_max_mib",
        "duration_seconds",
        "expected_messages",
        "success_messages",
        "failed_messages",
        "monitor_files"
    ]

    with open(OUTPUT_FILE, "w", newline="", encoding="utf-8-sig") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(results)

    print("=" * 55)
    print("EEWS - RESOURCE SUMMARY")
    print("=" * 55)

    for row in results:
        print(f"\nWorkload: {row['workload']} | Run ID: {row['run_id']}")
        print(f"Container: {row['container'] or 'Khong co du lieu'}")
        print(f"So mau: {row['sample_count']}")

        if row["sample_count"] > 0:
            print(f"CPU trung binh: {row['cpu_avg_percent']}%")
            print(f"CPU min/max: {row['cpu_min_percent']}% / {row['cpu_max_percent']}%")
            print(f"RAM trung binh: {row['memory_avg_mib']} MiB")
            print(
                f"RAM min/max: {row['memory_min_mib']} / "
                f"{row['memory_max_mib']} MiB"
            )

    print("\nDa luu ket qua tai:")
    print(OUTPUT_FILE)


if __name__ == "__main__":
    summarize()
