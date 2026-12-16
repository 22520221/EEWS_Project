
from pathlib import Path

import pandas as pd
import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt


ROOT = Path(__file__).resolve().parents[1]
RESULT_DIR = ROOT / "experiments" / "real_data_results" / "rd8"
FIGURE_DIR = RESULT_DIR / "figures"

FIGURE_DIR.mkdir(parents=True, exist_ok=True)

df = pd.read_csv(RESULT_DIR / "performance_results.csv")

ORDER = ["PYTHON", "SPARK1", "SPARK2"]

assert len(df) == 3
assert set(df["scenario"]) == set(ORDER)
assert df["scenario"].is_unique
assert df["run_id"].is_unique
assert df["status"].eq("PASS").all()
assert df["workload"].eq("RW3").all()
assert df["seed"].eq(42).all()
assert df["target_rate_msg_s"].eq(300).all()
assert df["target_duration_seconds"].eq(60).all()
assert df["expected_messages"].eq(18000).all()
assert df["received_messages"].eq(18000).all()
assert df["input_integrity"].eq(True).all()

for column in [
    "missing_messages",
    "duplicate_messages",
    "unexpected_messages",
    "payload_mismatches",
    "loss_rate_percent"
]:
    assert df[column].eq(0).all(), column

df = df.set_index("scenario").loc[ORDER].reset_index()

df["configuration"] = [
    "Python",
    "Spark 1 Worker",
    "Spark 2 Workers"
]

# Actual producer results from historical replay logs
import json

replay_dir = (
    ROOT / "data_provider" / "data"
    / "real_2026" / "replay_results"
)

producer_rates = []
producer_durations = []
dataset_hashes = []

for run_id in df["run_id"]:
    path = replay_dir / f"replay_RW3_{run_id}.json"

    with path.open(encoding="utf-8") as f:
        replay = json.load(f)

    assert replay["status"] == "PASS"
    assert replay["acknowledged"] == 18000
    assert replay["failed"] == 0
    assert replay["seed"] == 42

    producer_rates.append(replay["throughput_msg_s"])
    producer_durations.append(replay["elapsed_seconds"])
    dataset_hashes.append(replay["dataset_sha256"])

assert len(set(dataset_hashes)) == 1

df["dataset_sha256"] = dataset_hashes
df["producer_throughput_msg_s"] = producer_rates
df["producer_duration_seconds"] = producer_durations

baseline = df.iloc[0]

df["speedup_vs_python"] = (
    df["throughput_msg_s"]
    / baseline["throughput_msg_s"]
)

df["throughput_improvement_percent"] = (
    df["speedup_vs_python"] - 1
) * 100

df["avg_latency_reduction_percent"] = (
    1 - df["latency_avg_ms"]
    / baseline["latency_avg_ms"]
) * 100

df["p95_latency_reduction_percent"] = (
    1 - df["latency_p95_ms"]
    / baseline["latency_p95_ms"]
) * 100

df["target_rate_achievement_percent"] = (
    df["throughput_msg_s"]
    / df["target_rate_msg_s"]
) * 100

df["latency_avg_s"] = df["latency_avg_ms"] / 1000
df["latency_p95_s"] = df["latency_p95_ms"] / 1000

df.round(4).to_csv(
    RESULT_DIR / "real_data_summary.csv",
    index=False,
    encoding="utf-8-sig"
)

colors = ["#64748b", "#2563eb", "#0d9488"]


def plot_metric(column, title, ylabel, filename,
                target=None):

    fig, ax = plt.subplots(figsize=(8, 5))

    bars = ax.bar(
        df["configuration"],
        df[column],
        color=colors,
        width=0.55
    )

    ax.bar_label(bars, fmt="%.2f", padding=4)

    if target is not None:
        ax.axhline(
            target,
            color="red",
            linestyle="--",
            label=f"Target: {target}"
        )
        ax.legend()

    ax.set_title(title)
    ax.set_ylabel(ylabel)
    ax.set_ylim(
        0,
        max(df[column].max(), target or 0) * 1.2
    )

    ax.grid(axis="y", alpha=0.25)
    ax.set_axisbelow(True)

    fig.tight_layout()
    fig.savefig(
        FIGURE_DIR / filename,
        dpi=300,
        bbox_inches="tight"
    )
    plt.close(fig)


plot_metric(
    "throughput_msg_s",
    "REAL-2026 Pipeline Throughput",
    "Messages/second",
    "01_throughput.png",
    target=300
)

plot_metric(
    "latency_avg_s",
    "REAL-2026 Average Latency",
    "Seconds",
    "02_average_latency.png"
)

plot_metric(
    "latency_p95_s",
    "REAL-2026 P95 Latency",
    "Seconds",
    "03_p95_latency.png"
)

plot_metric(
    "cpu_avg_percent",
    "REAL-2026 Host CPU Usage",
    "CPU (%)",
    "04_cpu_usage.png"
)

plot_metric(
    "ram_avg_mib",
    "REAL-2026 Host Memory Usage",
    "Memory (MiB)",
    "05_memory_usage.png"
)

plot_metric(
    "speedup_vs_python",
    "REAL-2026 Throughput Speedup",
    "Speedup",
    "06_speedup.png",
    target=1
)

plot_metric(
    "producer_throughput_msg_s",
    "REAL-2026 Producer Throughput",
    "Messages/second",
    "07_producer_throughput.png",
    target=300
)

columns = [
    "configuration",
    "producer_throughput_msg_s",
    "throughput_msg_s",
    "speedup_vs_python",
    "throughput_improvement_percent",
    "avg_latency_reduction_percent",
    "p95_latency_reduction_percent"
]

print("\n===== RD8 FINAL SUMMARY =====")
print(df[columns].round(4).to_string(index=False))

print("\nTotal expected:", df["expected_messages"].sum())
print("Total received:", df["received_messages"].sum())
print("Total missing:", df["missing_messages"].sum())
print("Total duplicates:", df["duplicate_messages"].sum())
print("Payload mismatches:", df["payload_mismatches"].sum())

print("\nSummary:", RESULT_DIR / "real_data_summary.csv")
print("Figures:", FIGURE_DIR)
print("Status: PASS")
