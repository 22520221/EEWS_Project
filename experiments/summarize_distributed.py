
from pathlib import Path

import pandas as pd
import matplotlib.pyplot as plt


BASE_DIR = Path(__file__).resolve().parent

RESULTS_DIR = BASE_DIR / "distributed_results"
FIGURES_DIR = RESULTS_DIR / "figures"

FIGURES_DIR.mkdir(parents=True, exist_ok=True)

SCENARIOS = ["DS-S1", "DS-S2", "DS-S3"]
WORKLOADS = ["DS-W1", "DS-W2", "DS-W3"]

LABELS = {
    "DS-S1": "Python",
    "DS-S2": "Spark 1 Worker",
    "DS-S3": "Spark 2 Workers"
}

COLORS = ["#64748B", "#2563EB", "#059669"]

STATIONS = {
    "DS-W1": 100,
    "DS-W2": 500,
    "DS-W3": 1000
}

TARGET_RATES = {
    "DS-W1": 20,
    "DS-W2": 100,
    "DS-W3": 300
}


def load_results():

    df = pd.read_csv(
        RESULTS_DIR / "performance_results.csv"
    )

    validation = pd.read_csv(
        RESULTS_DIR / "benchmark_validation.csv"
    )

    assert len(df) == 9
    assert len(validation) == 18

    assert df["status"].eq("PASS").all()
    assert validation["status"].eq("PASS").all()

    assert not df.duplicated(
        ["scenario", "workload"]
    ).any()

    assert set(zip(
        df["scenario"], df["workload"]
    )) == {
        (s, w)
        for s in SCENARIOS
        for w in WORKLOADS
    }

    return df


def create_summary(df):

    summary = df.copy()

    summary["scenario_name"] = (
        summary["scenario"].map(LABELS)
    )

    summary["station_count"] = (
        summary["workload"].map(STATIONS)
    )

    summary["target_rate_msg_s"] = (
        summary["workload"].map(TARGET_RATES)
    )

    summary["target_achievement_percent"] = (
        summary["throughput_msg_s"]
        / summary["target_rate_msg_s"]
        * 100
    )

    columns = [
        "scenario",
        "scenario_name",
        "workload",
        "station_count",
        "target_rate_msg_s",
        "expected_messages",
        "received_messages",
        "throughput_msg_s",
        "target_achievement_percent",
        "latency_avg_ms",
        "latency_p95_ms",
        "latency_max_ms",
        "cpu_avg_percent",
        "ram_avg_mib",
        "loss_rate_percent",
        "duplicate_messages",
        "status"
    ]

    summary = summary[columns]

    output = RESULTS_DIR / "distributed_summary.csv"

    summary.round(4).to_csv(
        output,
        index=False,
        encoding="utf-8-sig"
    )

    print(f"Created: {output.name}")

    return summary


def create_scaling_summary(df):

    metrics = [
        "throughput_msg_s",
        "latency_avg_ms",
        "latency_p95_ms",
        "cpu_avg_percent",
        "ram_avg_mib"
    ]

    rows = []

    for workload in WORKLOADS:

        s2 = df[
            (df["scenario"] == "DS-S2")
            & (df["workload"] == workload)
        ].iloc[0]

        s3 = df[
            (df["scenario"] == "DS-S3")
            & (df["workload"] == workload)
        ].iloc[0]

        row = {
            "workload": workload,
            "station_count": STATIONS[workload]
        }

        for metric in metrics:

            row[f"{metric}_s2"] = s2[metric]
            row[f"{metric}_s3"] = s3[metric]

            row[f"{metric}_change_percent"] = (
                (s3[metric] - s2[metric])
                / s2[metric]
                * 100
            )

        row["throughput_speedup"] = (
            s3["throughput_msg_s"]
            / s2["throughput_msg_s"]
        )

        rows.append(row)

    output = (
        RESULTS_DIR / "distributed_scaling_summary.csv"
    )

    pd.DataFrame(rows).round(4).to_csv(
        output,
        index=False,
        encoding="utf-8-sig"
    )

    print(f"Created: {output.name}")


def plot_metric(
    df, metric, title, ylabel, filename
):

    pivot = df.pivot(
        index="workload",
        columns="scenario",
        values=metric
    )

    pivot = pivot.reindex(
        index=WORKLOADS,
        columns=SCENARIOS
    )

    pivot = pivot.rename(columns=LABELS)

    ax = pivot.plot(
        kind="bar",
        figsize=(10, 6),
        color=COLORS,
        width=0.75
    )

    ax.set_title(title, fontsize=14)
    ax.set_xlabel("Workload")
    ax.set_ylabel(ylabel)

    ax.set_xticklabels(
        [
            "DS-W1\n100 stations",
            "DS-W2\n500 stations",
            "DS-W3\n1000 stations"
        ],
        rotation=0
    )

    ax.grid(
        axis="y",
        linestyle="--",
        alpha=0.3
    )

    ax.set_axisbelow(True)
    ax.set_ylim(bottom=0)
    ax.margins(y=0.15)

    ax.legend(loc="upper left")

    for container in ax.containers:

        ax.bar_label(
            container,
            fmt="%.2f",
            padding=3,
            fontsize=8
        )

    plt.tight_layout()

    output = FIGURES_DIR / filename

    plt.savefig(
        output,
        dpi=200,
        bbox_inches="tight"
    )

    plt.close()

    print(f"Created: {output.name}")


def main():

    df = load_results()

    print("\n===== DISTRIBUTED SUMMARY =====")

    create_summary(df)
    create_scaling_summary(df)

    charts = [
        (
            "throughput_msg_s",
            "Distributed Streaming Throughput",
            "Throughput (msg/s)",
            "01_distributed_throughput.png"
        ),
        (
            "latency_avg_ms",
            "Average End-to-End Ingestion Latency",
            "Latency (ms)",
            "02_distributed_average_latency.png"
        ),
        (
            "latency_p95_ms",
            "P95 End-to-End Ingestion Latency",
            "Latency (ms)",
            "03_distributed_p95_latency.png"
        ),
        (
            "cpu_avg_percent",
            "Average Host CPU Usage",
            "CPU Usage (%)",
            "04_distributed_cpu.png"
        ),
        (
            "ram_avg_mib",
            "Average Host Memory Usage",
            "Memory Usage (MiB)",
            "05_distributed_memory.png"
        )
    ]

    for chart in charts:
        plot_metric(df, *chart)

    print("\n===== SUMMARY =====")
    print(f"Experiments: {len(df)}")
    print(f"Passed: {df['status'].eq('PASS').sum()}")
    print(f"Messages: {df['received_messages'].sum()}")
    print(f"Total loss: {df['missing_messages'].sum()}")
    print(f"Duplicates: {df['duplicate_messages'].sum()}")
    print(f"Figures: {len(charts)}")
    print("TEST RESULT: PASS")


if __name__ == "__main__":
    main()
