
import json
from pathlib import Path

import pandas as pd
import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import numpy as np


ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "experiments" / "real_data_results"
OUT = RESULTS / "rd9"
FIGURES = OUT / "figures"

OUT.mkdir(parents=True, exist_ok=True)
FIGURES.mkdir(parents=True, exist_ok=True)


def load_json(path):
    with path.open(encoding="utf-8") as f:
        return json.load(f)


def save_csv(df, filename):
    df.round(4).to_csv(
        OUT / filename,
        index=False,
        encoding="utf-8-sig"
    )


# ==================================================
# RD9.1 - Dataset characteristics
# ==================================================

dataset = load_json(
    ROOT / "data_provider" / "data" / "real_2026"
    / "processed" / "preprocessing_summary.json"
)

assert dataset["status"] == "PASS"
assert dataset["accounting"] == "PASS"

assert (
    dataset["candidate_windows"]
    == dataset["output_windows"]
    + dataset["overlapping_windows"]
)

assert (
    dataset["valid_samples"]
    == dataset["output_samples"]
    + dataset["overlapping_samples"]
    + dataset["discarded_tail_samples"]
)

total_windows = dataset["output_windows"]

dataset_summary = pd.DataFrame([{
    "dataset": dataset["dataset_name"],
    "input_waveforms": dataset["input_waveforms"],
    "valid_waveforms": dataset["valid_waveforms"],
    "rejected_waveforms": dataset["rejected_waveforms"],
    "input_samples": dataset["input_samples"],
    "output_samples": dataset["output_samples"],
    "candidate_windows": dataset["candidate_windows"],
    "overlapping_windows": dataset["overlapping_windows"],
    "overlap_percent": (
        dataset["overlapping_windows"]
        / dataset["candidate_windows"] * 100
    ),
    "output_windows": total_windows,
    "earthquake_events": dataset["earthquake_events"],
    "unique_stations": dataset["unique_stations"],
    "cumulative_duration_hours":
        dataset["cumulative_duration_hours"],
    "output_size_mib": dataset["output_size_mib"],
    "sha256": dataset["output_sha256"],
    "status": "PASS"
}])

save_csv(dataset_summary, "dataset_summary.csv")

providers = pd.DataFrame([
    {
        "provider": provider,
        "windows": count,
        "percentage": count / total_windows * 100
    }
    for provider, count
    in dataset["windows_by_provider"].items()
])

rates = pd.DataFrame([
    {
        "sampling_rate_hz": float(rate),
        "windows": count,
        "percentage": count / total_windows * 100
    }
    for rate, count
    in dataset["windows_by_sampling_rate"].items()
]).sort_values("sampling_rate_hz")

assert providers["windows"].sum() == total_windows
assert rates["windows"].sum() == total_windows

save_csv(providers, "dataset_providers.csv")
save_csv(rates, "dataset_sampling_rates.csv")


# ==================================================
# RD9.2 - End-to-end pipeline
# ==================================================

rd7 = load_json(
    RESULTS / "rd7" / "verification_RW2.json"
)

assert rd7["status"] == "PASS"
assert all(rd7["checks"].values())

stages = pd.DataFrame([
    {"stage": stage, **metrics}
    for stage, metrics in rd7["stages"].items()
])

assert stages["status"].eq("PASS").all()
assert stages["missing"].eq(0).all()
assert stages["duplicates"].eq(0).all()
assert stages["unexpected"].eq(0).all()
assert stages["received"].eq(stages["expected"]).all()

save_csv(stages, "pipeline_integrity.csv")

latency = pd.DataFrame([
    {"stage": stage, **metrics}
    for stage, metrics in rd7["latency"].items()
])

save_csv(latency, "pipeline_latency.csv")


# ==================================================
# RD9.3 - Synthetic versus real seismic data
# ==================================================

rd8 = pd.read_csv(
    RESULTS / "rd8" / "real_data_summary.csv"
)

ds = pd.read_csv(
    ROOT / "experiments" / "distributed_results"
    / "distributed_summary.csv"
)

ds = ds[ds["workload"] == "DS-W3"].copy()

ds = ds.rename(
    columns={"scenario_name": "configuration"}
)

order = [
    "Python",
    "Spark 1 Worker",
    "Spark 2 Workers"
]

assert len(rd8) == 3
assert len(ds) == 3
assert rd8["status"].eq("PASS").all()
assert ds["status"].eq("PASS").all()
assert rd8["expected_messages"].eq(18000).all()
assert ds["expected_messages"].eq(18000).all()
assert rd8["received_messages"].eq(18000).all()
assert ds["received_messages"].eq(18000).all()
assert rd8["target_rate_msg_s"].eq(300).all()
assert ds["target_rate_msg_s"].eq(300).all()
assert rd8["dataset_sha256"].eq(
    dataset["output_sha256"]
).all()

metrics = [
    "configuration",
    "throughput_msg_s",
    "latency_avg_ms",
    "latency_p95_ms",
    "cpu_avg_percent",
    "ram_avg_mib",
    "loss_rate_percent"
]

comparison = ds[metrics].merge(
    rd8[metrics],
    on="configuration",
    suffixes=("_synthetic", "_real"),
    validate="one_to_one"
)

comparison = (
    comparison.set_index("configuration")
    .loc[order]
    .reset_index()
)

comparison["throughput_reduction_percent"] = (
    1 - comparison["throughput_msg_s_real"]
    / comparison["throughput_msg_s_synthetic"]
) * 100

comparison["avg_latency_ratio"] = (
    comparison["latency_avg_ms_real"]
    / comparison["latency_avg_ms_synthetic"]
)

save_csv(
    comparison,
    "synthetic_vs_real_comparison.csv"
)


# ==================================================
# RD9.4 - Research gap and scaling
# ==================================================

scaling = rd8.set_index("configuration").loc[
    order
].reset_index()

scaling_columns = [
    "configuration",
    "spark_workers",
    "producer_throughput_msg_s",
    "throughput_msg_s",
    "latency_avg_ms",
    "latency_p95_ms",
    "speedup_vs_python",
    "throughput_improvement_percent",
    "avg_latency_reduction_percent",
    "p95_latency_reduction_percent",
    "cpu_avg_percent",
    "ram_avg_mib"
]

save_csv(
    scaling[scaling_columns],
    "research_scaling_summary.csv"
)


# ==================================================
# Research figures
# ==================================================

def finish_figure(fig, filename):
    fig.tight_layout()
    fig.savefig(
        FIGURES / filename,
        dpi=300,
        bbox_inches="tight"
    )
    plt.close(fig)


# Figure 1: Dataset providers
fig, ax = plt.subplots(figsize=(7, 5))

ax.pie(
    providers["windows"],
    labels=providers["provider"].str.title(),
    autopct="%1.2f%%",
    startangle=90,
    colors=["#2563eb", "#0d9488"]
)

ax.set_title("REAL-2026 Dataset by Provider")

finish_figure(fig, "01_dataset_providers.png")


# Figure 2: Sampling rates
fig, ax = plt.subplots(figsize=(7, 5))

bars = ax.bar(
    rates["sampling_rate_hz"].astype(int).astype(str),
    rates["windows"],
    color="#2563eb"
)

ax.bar_label(bars, padding=4)
ax.set_xlabel("Sampling rate (Hz)")
ax.set_ylabel("Waveform windows")
ax.set_title("REAL-2026 Sampling Rate Distribution")
ax.set_ylim(0, rates["windows"].max() * 1.2)

finish_figure(fig, "02_sampling_rates.png")


# Figure 3: Pipeline integrity
fig, ax = plt.subplots(figsize=(8, 5))

x = np.arange(len(stages))

ax.bar(
    x - 0.18,
    stages["expected"],
    width=0.36,
    label="Expected",
    color="#94a3b8"
)

bars = ax.bar(
    x + 0.18,
    stages["received"],
    width=0.36,
    label="Received",
    color="#2563eb"
)

ax.bar_label(bars, padding=3)
ax.set_xticks(x, stages["stage"].str.title())
ax.set_ylabel("Messages")
ax.set_title("REAL-2026 End-to-End Pipeline Integrity")
ax.set_ylim(0, stages["expected"].max() * 1.2)
ax.legend()

finish_figure(fig, "03_pipeline_integrity.png")


def comparison_plot(metric, title, ylabel,
                    filename, divisor=1):

    fig, ax = plt.subplots(figsize=(9, 5))

    x = np.arange(len(comparison))

    synthetic = comparison[
        f"{metric}_synthetic"
    ] / divisor

    real = comparison[
        f"{metric}_real"
    ] / divisor

    b1 = ax.bar(
        x - 0.18, synthetic,
        width=0.36,
        label="Synthetic",
        color="#94a3b8"
    )

    b2 = ax.bar(
        x + 0.18, real,
        width=0.36,
        label="Real waveform",
        color="#2563eb"
    )

    ax.bar_label(b1, fmt="%.3f", padding=3)
    ax.bar_label(b2, fmt="%.3f", padding=3)

    ax.set_xticks(x, comparison["configuration"])
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.set_ylim(
        0,
        max(synthetic.max(), real.max()) * 1.25
    )

    ax.legend()
    ax.grid(axis="y", alpha=0.2)
    ax.set_axisbelow(True)

    finish_figure(fig, filename)


comparison_plot(
    "throughput_msg_s",
    "Synthetic vs Real Waveform Throughput",
    "Messages/second",
    "04_throughput_comparison.png"
)

comparison_plot(
    "latency_avg_ms",
    "Synthetic vs Real Waveform Average Latency",
    "Seconds",
    "05_average_latency_comparison.png",
    divisor=1000
)

comparison_plot(
    "latency_p95_ms",
    "Synthetic vs Real Waveform P95 Latency",
    "Seconds",
    "06_p95_latency_comparison.png",
    divisor=1000
)


# Figure 7: Pipeline latency
fig, ax = plt.subplots(figsize=(8, 5))

x = np.arange(len(latency))

b1 = ax.bar(
    x - 0.18,
    latency["avg_ms"] / 1000,
    width=0.36,
    label="Average",
    color="#2563eb"
)

b2 = ax.bar(
    x + 0.18,
    latency["p95_ms"] / 1000,
    width=0.36,
    label="P95",
    color="#0d9488"
)

ax.bar_label(b1, fmt="%.2f", padding=3)
ax.bar_label(b2, fmt="%.2f", padding=3)

ax.set_xticks(x, ["Producer to Alert",
                  "Producer to Archive"])
ax.set_ylabel("Seconds")
ax.set_title("REAL-2026 Pipeline Stage Latency")
ax.set_ylim(0, latency["p95_ms"].max() / 1000 * 1.2)
ax.legend()

finish_figure(fig, "07_pipeline_latency.png")


# ==================================================
# Final research summary
# ==================================================

best = rd8.loc[rd8["throughput_msg_s"].idxmax()]

summary = {
    "dataset": dataset_summary.iloc[0].to_dict(),
    "pipeline": {
        "run_id": rd7["run_id"],
        "expected_messages": rd7["expected_messages"],
        "detected_windows": rd7["detected_windows"],
        "detection_trigger_percent":
            rd7["detection_trigger_percent"],
        "alerts_by_provider": rd7["alerts_by_provider"],
        "latency": rd7["latency"],
        "storage_waveform_records":
            rd7["storage_waveform_records"],
        "status": rd7["status"]
    },
    "distributed_benchmark": {
        "total_expected": int(
            rd8["expected_messages"].sum()
        ),
        "total_received": int(
            rd8["received_messages"].sum()
        ),
        "best_observed_configuration":
            best["configuration"],
        "best_throughput_msg_s":
            float(best["throughput_msg_s"]),
        "throughput_improvement_percent":
            float(best["throughput_improvement_percent"]),
        "avg_latency_reduction_percent":
            float(best["avg_latency_reduction_percent"]),
        "p95_latency_reduction_percent":
            float(best["p95_latency_reduction_percent"])
    },
    "limitations": [
        "One run per benchmark configuration.",
        "Spark workers share one physical host.",
        "Actual producer rates differ across configurations.",
        "Synthetic and real workloads differ in payload and station count.",
        "P95 calculation methods differ between DS and RD8.",
        "Historical replay is not live earthquake warning.",
        "Repeated windows are not independent observations.",
        "Detection trigger rate is not detection accuracy.",
        "Archive storage contains metadata, not full waveforms.",
        "Resource contention is suspected but not proven."
    ],
    "status": "PASS"
}

with (OUT / "research_summary.json").open(
    "w", encoding="utf-8"
) as f:
    json.dump(
        summary,
        f,
        indent=2,
        ensure_ascii=False,
        default=str
    )

print("\n===== RD9 RESEARCH SUMMARY =====")
print("Dataset windows:", total_windows)
print("Earthquake events:", dataset["earthquake_events"])
print("Unique stations:", dataset["unique_stations"])
print("RD7 messages:", rd7["expected_messages"])
print("RD8 messages:", rd8["received_messages"].sum())

print("\n===== SYNTHETIC VS REAL =====")

print(comparison[[
    "configuration",
    "throughput_msg_s_synthetic",
    "throughput_msg_s_real",
    "throughput_reduction_percent",
    "avg_latency_ratio"
]].round(4).to_string(index=False))

print("\nBest configuration:", best["configuration"])
print("Throughput:", best["throughput_msg_s"])
print("Throughput improvement:",
      best["throughput_improvement_percent"])
print("Average latency reduction:",
      best["avg_latency_reduction_percent"])

print("\nCSV files:", len(list(OUT.glob("*.csv"))))
print("Figures:", len(list(FIGURES.glob("*.png"))))
print("Output:", OUT)
print("Status: PASS")
