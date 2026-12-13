
import csv
import statistics
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
RESULT_DIR = BASE_DIR / "results"

PERFORMANCE_FILE = RESULT_DIR / "workload_summary.csv"
RESOURCE_FILE = RESULT_DIR / "resource_summary.csv"
OUTPUT_FILE = RESULT_DIR / "final_experiment_summary.csv"


def read_csv(path):
    with path.open("r", encoding="utf-8-sig", newline="") as file:
        return list(csv.DictReader(file))


# Đọc kết quả hiệu năng
performance_rows = read_csv(PERFORMANCE_FILE)

# Đọc kết quả tài nguyên, chỉ lấy các lần đo hợp lệ
resource_rows = [
    row for row in read_csv(RESOURCE_FILE)
    if int(row["sample_count"]) > 0
]

# Gom nhóm kết quả tài nguyên theo workload
resource_groups = {}

for row in resource_rows:
    workload = row["workload"]

    if workload not in resource_groups:
        resource_groups[workload] = {
            "cpu": [],
            "memory": [],
            "sample_count": []
        }

    resource_groups[workload]["cpu"].append(
        float(row["cpu_avg_percent"])
    )
    resource_groups[workload]["memory"].append(
        float(row["memory_avg_mib"])
    )
    resource_groups[workload]["sample_count"].append(
        int(row["sample_count"])
    )


# Kết hợp hiệu năng và tài nguyên
final_rows = []

for performance in performance_rows:
    workload = performance["workload"]
    resource = resource_groups.get(workload)

    if not resource:
        raise ValueError(
            f"Khong tim thay du lieu tai nguyen cho {workload}"
        )

    final_rows.append({
        "workload": workload,
        "run_count": performance["run_count"],
        "expected_messages_per_run":
            performance["expected_messages_per_run"],
        "received_messages_avg":
            performance["received_messages_avg"],
        "throughput_avg_msg_per_sec":
            performance["throughput_avg_msg_per_sec"],
        "throughput_stddev":
            performance["throughput_stddev"],
        "latency_avg_ms":
            performance["latency_avg_ms"],
        "latency_stddev_ms":
            performance["latency_stddev_ms"],
        "latency_p95_avg_ms":
            performance["latency_p95_avg_ms"],
        "latency_p95_stddev_ms":
            performance["latency_p95_stddev_ms"],
        "message_loss_rate_avg_percent":
            performance["message_loss_rate_avg_percent"],
        "resource_run_count": len(resource["cpu"]),
        "cpu_avg_percent": round(
            statistics.mean(resource["cpu"]), 2
        ),
        "memory_avg_mib": round(
            statistics.mean(resource["memory"]), 2
        ),
        "resource_sample_count_avg": round(
            statistics.mean(resource["sample_count"]), 2
        )
    })


# Ghi file CSV tổng hợp
fieldnames = list(final_rows[0].keys())

with OUTPUT_FILE.open(
    "w", encoding="utf-8-sig", newline=""
) as file:
    writer = csv.DictWriter(file, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(final_rows)

print("=" * 55)
print("EEWS - FINAL EXPERIMENT SUMMARY")
print("=" * 55)

for row in final_rows:
    print(
        f'{row["workload"]}: '
        f'Throughput={row["throughput_avg_msg_per_sec"]} msg/s, '
        f'Latency={row["latency_avg_ms"]} ms, '
        f'P95={row["latency_p95_avg_ms"]} ms, '
        f'CPU={row["cpu_avg_percent"]}%, '
        f'RAM={row["memory_avg_mib"]} MiB, '
        f'Loss={row["message_loss_rate_avg_percent"]}%'
    )

print("=" * 55)
print(f"Da tao file: {OUTPUT_FILE}")
