
import csv
from pathlib import Path

import matplotlib.pyplot as plt


# Duong dan du lieu
BASE_DIR = Path(__file__).resolve().parent
RESULT_DIR = BASE_DIR / "results"
INPUT_FILE = RESULT_DIR / "final_experiment_summary.csv"
FIGURE_DIR = RESULT_DIR / "figures"

FIGURE_DIR.mkdir(parents=True, exist_ok=True)

# Doc du lieu CSV
with INPUT_FILE.open("r", encoding="utf-8-sig", newline="") as file:
    data = list(csv.DictReader(file))

workloads = [row["workload"] for row in data]

# Chuyen du lieu sang dang so
throughput = [
    float(row["throughput_avg_msg_per_sec"]) for row in data
]
latency = [
    float(row["latency_avg_ms"]) for row in data
]
latency_p95 = [
    float(row["latency_p95_avg_ms"]) for row in data
]
cpu = [
    float(row["cpu_avg_percent"]) for row in data
]
memory = [
    float(row["memory_avg_mib"]) for row in data
]


def save_bar_chart(values, title, ylabel, filename, decimals=2):
    fig, ax = plt.subplots(figsize=(9, 5.5))

    bars = ax.bar(workloads, values)

    ax.set_title(title, fontsize=14, fontweight="bold")
    ax.set_xlabel("Workload", fontsize=11)
    ax.set_ylabel(ylabel, fontsize=11)
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    ax.set_axisbelow(True)

    # Hien thi gia tri tren moi cot
    for bar, value in zip(bars, values):
        ax.annotate(
            f"{value:.{decimals}f}",
            (bar.get_x() + bar.get_width() / 2, bar.get_height()),
            xytext=(0, 5),
            textcoords="offset points",
            ha="center",
            fontsize=10
        )

    fig.tight_layout()

    output_path = FIGURE_DIR / filename
    fig.savefig(output_path, dpi=300, bbox_inches="tight")
    plt.close(fig)

    print(f"Da tao: {output_path}")


# Bieu do 1: Throughput
save_bar_chart(
    throughput,
    "Throughput theo Workload",
    "Throughput (messages/second)",
    "01_throughput.png"
)

# Bieu do 2: Latency trung binh
save_bar_chart(
    latency,
    "Average Latency theo Workload",
    "Latency (ms)",
    "02_average_latency.png"
)

# Bieu do 3: Latency P95
save_bar_chart(
    latency_p95,
    "P95 Latency theo Workload",
    "P95 Latency (ms)",
    "03_p95_latency.png"
)

# Bieu do 4: CPU
save_bar_chart(
    cpu,
    "CPU Usage cua Kafka theo Workload",
    "CPU Usage (%)",
    "04_cpu_usage.png"
)

# Bieu do 5: RAM
save_bar_chart(
    memory,
    "Memory Usage cua Kafka theo Workload",
    "Memory Usage (MiB)",
    "05_memory_usage.png"
)

print("\n" + "=" * 50)
print("DA HOAN THANH 5 BIEU DO")
print(f"Thu muc luu: {FIGURE_DIR}")
print("=" * 50)
