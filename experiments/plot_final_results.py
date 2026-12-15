import csv
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np


BASE_DIR = Path(__file__).resolve().parent
RESULTS_DIR = BASE_DIR / "scaling_results"
FIGURES_DIR = RESULTS_DIR / "figures"

FIGURES_DIR.mkdir(parents=True, exist_ok=True)


def read_csv(filename):
    with open(
        RESULTS_DIR / filename,
        encoding="utf-8-sig",
        newline=""
    ) as file:
        return list(csv.DictReader(file))


def save_figure(filename):
    plt.tight_layout()
    plt.savefig(
        FIGURES_DIR / filename,
        dpi=300,
        bbox_inches="tight"
    )
    plt.close()
    print(f"Created: {filename}")


def grouped_bar(labels, series, title, ylabel, filename):
    x = np.arange(len(labels))
    width = 0.8 / len(series)

    fig, ax = plt.subplots(figsize=(9, 5))

    for i, (name, values) in enumerate(series.items()):
        offset = (i - (len(series) - 1) / 2) * width

        bars = ax.bar(
            x + offset,
            values,
            width,
            label=name
        )

        ax.bar_label(
            bars,
            fmt="%.2f",
            padding=3,
            fontsize=8
        )

    ax.set_title(title)
    ax.set_ylabel(ylabel)
    ax.set_xticks(x)
    ax.set_xticklabels(labels)
    ax.grid(axis="y", alpha=0.25)
    ax.margins(y=0.18)

    if len(series) > 1:
        ax.legend()

    save_figure(filename)


# Load official experiment results

performance = read_csv("scaling_performance.csv")
resources = read_csv("scaling_resource_summary.csv")
benchmark = read_csv("multiprocessing_benchmark_summary.csv")
pipeline = read_csv("multiprocessing_pipeline_summary.csv")

scenarios = ["S1", "S2", "S3"]

official_runs = {
    "S1": "11432458",
    "S2": "9E49594D",
    "S3": "7FC1F0B8"
}

mp_labels = [
    "Sequential",
    "2 Workers",
    "4 Workers"
]

worker_counts = [0, 2, 4]


def scaling_values(topic, field):
    return [
        float(next(
            row[field]
            for row in performance
            if row["scenario"] == scenario
            and row["run_id"] == official_runs[scenario]
            and row["topic"] == topic
        ))
        for scenario in scenarios
    ]


def resource_values(field):
    return [
        float(next(
            row[field]
            for row in resources
            if row["scenario"] == scenario
            and row["run_id"] == official_runs[scenario]
        ))
        for scenario in scenarios
    ]


def mp_values(rows, field):
    return [
        float(next(
            row[field]
            for row in rows
            if int(row["workers"]) == workers
        ))
        for workers in worker_counts
    ]


# 1. Scaling Throughput

grouped_bar(
    scenarios,
    {
        "Detector": scaling_values(
            "p_wave_results",
            "throughput_msg_per_sec"
        ),
        "Archiver": scaling_values(
            "archive_events",
            "throughput_msg_per_sec"
        )
    },
    "Multi-container Scaling Throughput",
    "Throughput (messages/s)",
    "01_scaling_throughput.png"
)


# 2. Scaling Latency
# Convert milliseconds to seconds for readability.

grouped_bar(
    scenarios,
    {
        "Detector Average": [
            v / 1000 for v in scaling_values(
                "p_wave_results", "latency_avg_ms"
            )
        ],
        "Detector P95": [
            v / 1000 for v in scaling_values(
                "p_wave_results", "latency_p95_ms"
            )
        ],
        "Archiver Average": [
            v / 1000 for v in scaling_values(
                "archive_events", "latency_avg_ms"
            )
        ],
        "Archiver P95": [
            v / 1000 for v in scaling_values(
                "archive_events", "latency_p95_ms"
            )
        ]
    },
    "Multi-container Scaling Latency",
    "Latency (seconds)",
    "02_scaling_latency.png"
)


# 3. Scaling CPU

grouped_bar(
    scenarios,
    {
        "Average CPU": resource_values("cpu_avg_percent"),
        "Maximum Observed CPU": resource_values(
            "cpu_max_percent"
        )
    },
    "Multi-container Scaling CPU Usage",
    "CPU Usage (%)",
    "03_scaling_cpu.png"
)


# 4. Scaling Memory

grouped_bar(
    scenarios,
    {
        "Average Memory": resource_values("memory_avg_mib"),
        "Maximum Observed Memory": resource_values(
            "memory_max_mib"
        )
    },
    "Multi-container Scaling Memory Usage",
    "Memory (MiB)",
    "04_scaling_memory.png"
)


# 5. Multiprocessing Throughput

grouped_bar(
    mp_labels,
    {
        "Throughput": mp_values(
            benchmark,
            "throughput_msg_s"
        )
    },
    "Multiprocessing Benchmark Throughput",
    "Throughput (messages/s)",
    "05_multiprocessing_throughput.png"
)


# 6. Multiprocessing Batch Duration

first = np.array(
    mp_values(pipeline, "first_batch_duration_ms")
)

remaining = np.array(
    mp_values(pipeline, "remaining_batch_duration_ms")
)

x = np.arange(len(mp_labels))

fig, ax = plt.subplots(figsize=(9, 5))

ax.bar(
    x,
    first,
    label="First Batch"
)

ax.bar(
    x,
    remaining,
    bottom=first,
    label="Remaining Batches"
)

for i, total in enumerate(first + remaining):
    ax.text(
        i,
        total + 25,
        f"{total:.2f}",
        ha="center"
    )

ax.set_title("Multiprocessing Batch Processing Duration")
ax.set_ylabel("Duration (ms)")
ax.set_xticks(x)
ax.set_xticklabels(mp_labels)
ax.legend()
ax.grid(axis="y", alpha=0.25)
ax.margins(y=0.18)

save_figure("06_multiprocessing_batch_duration.png")

print("\nAll 6 figures created successfully.")
print(f"Output directory: {FIGURES_DIR}")
