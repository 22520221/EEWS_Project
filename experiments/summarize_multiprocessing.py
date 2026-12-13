
import csv
import re
import statistics
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[1]
RESULTS_DIR = ROOT_DIR / "experiments" / "scaling_results"

CONFIGS = [
    ("MPSEQ01", "sequential", 0),
    ("MPWORKER02", "multiprocessing", 2),
    ("MPWORKER04", "multiprocessing", 4),
]


def read_csv(filename):
    path = RESULTS_DIR / filename

    with path.open("r", encoding="utf-8-sig", newline="") as file:
        return list(csv.DictReader(file))


def read_log(filename):
    return (RESULTS_DIR / filename).read_text(
        encoding="utf-8"
    )


def write_csv(filename, rows):
    if not rows:
        raise ValueError(f"No data: {filename}")

    path = RESULTS_DIR / filename

    with path.open(
        "w",
        encoding="utf-8-sig",
        newline=""
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=list(rows[0].keys())
        )

        writer.writeheader()
        writer.writerows(rows)

    print(f"CSV saved: {path.name}")


# ============================================================
# 1. BENCHMARK SUMMARY
# ============================================================

def summarize_benchmark():
    rows = read_csv("multiprocessing_validation.csv")

    if len(rows) != 9:
        raise ValueError("Expected 9 benchmark rows")

    summary = []
    baseline_duration = None
    baseline_throughput = None

    for run_id, mode, workers in CONFIGS:
        data = [
            row for row in rows
            if row["mode"] == mode
            and int(row["workers"]) == workers
        ]

        if len(data) != 3:
            raise ValueError(
                f"Invalid repetitions: {mode}/{workers}"
            )

        if {int(row["repetition"]) for row in data} != {1, 2, 3}:
            raise ValueError("Invalid repetition IDs")

        for row in data:
            if (
                int(row["batch_size"]) != 32
                or int(row["total_messages"]) != 1000
                or int(row["waveform_messages"]) != 800
                or int(row["amplitude_messages"]) != 200
            ):
                raise ValueError("Inconsistent benchmark workload")

        durations = [
            float(row["duration_seconds"])
            for row in data
        ]

        if any(value <= 0 for value in durations):
            raise ValueError("Invalid benchmark duration")

        startup_values = {
            float(row["startup_warmup_seconds"])
            for row in data
        }

        if len(startup_values) != 1:
            raise ValueError("Inconsistent startup values")

        mean_duration = statistics.mean(durations)

        total_messages = sum(
            int(row["total_messages"])
            for row in data
        )

        throughput = total_messages / sum(durations)

        identical_count = sum(
            row["identical_results"].strip().lower() == "true"
            for row in data
        )

        if identical_count != len(data):
            raise ValueError("Benchmark result mismatch")

        if baseline_duration is None:
            baseline_duration = mean_duration
            baseline_throughput = throughput

        speedup = baseline_duration / mean_duration

        throughput_change = (
            throughput / baseline_throughput - 1
        ) * 100

        summary.append({
            "mode": mode,
            "workers": workers,
            "batch_size": 32,
            "repetitions": len(data),
            "messages_per_run": 1000,
            "total_message_executions": total_messages,
            "startup_warmup_ms": round(
                next(iter(startup_values)) * 1000, 3
            ),
            "mean_duration_ms": round(
                mean_duration * 1000, 3
            ),
            "min_duration_ms": round(
                min(durations) * 1000, 3
            ),
            "max_duration_ms": round(
                max(durations) * 1000, 3
            ),
            "std_duration_ms": round(
                statistics.stdev(durations) * 1000, 3
            ),
            "throughput_msg_s": round(throughput, 2),
            "speedup": round(speedup, 4),
            "throughput_change_percent": round(
                throughput_change, 2
            ),
            "identical_result_runs": identical_count,
            "status": "PASS",
        })

    return summary


# ============================================================
# 2. PIPELINE SUMMARY
# ============================================================

BATCH_PATTERN = re.compile(
    r"Batch completed \| Mode: (\w+)"
    r" \| Workers: (\d+)"
    r" \| Records: (\d+)"
    r" \| Duration: ([\d.]+) ms"
)


def summarize_pipeline():
    validation = read_csv(
        "multiprocessing_pipeline_validation.csv"
    )

    expected_topics = {
        "seismic_raw": 30,
        "p_wave_results": 30,
        "archive_events": 30,
        "alerts": 15,
    }

    expected_cases = {
        (run_id, topic)
        for run_id, _, _ in CONFIGS
        for topic in expected_topics
    }

    actual_cases = {
        (row["run_id"], row["topic"])
        for row in validation
    }

    if (
        len(validation) != 12
        or actual_cases != expected_cases
    ):
        raise ValueError("Invalid pipeline validation cases")

    summary = []

    for run_id, mode, workers in CONFIGS:
        prefix = run_id.lower()

        detector_log = read_log(
            f"{prefix}_detector.log"
        )

        archiver_log = read_log(
            f"{prefix}_archiver.log"
        )

        dss_log = read_log(
            f"{prefix}_dss.log"
        )

        batches = BATCH_PATTERN.findall(detector_log)

        if not batches:
            raise ValueError(f"No batch data: {run_id}")

        batch_records = []
        batch_durations = []

        for batch_mode, batch_workers, records, duration in batches:
            if batch_mode != mode or int(batch_workers) != workers:
                raise ValueError(
                    f"Invalid batch configuration: {run_id}"
                )

            batch_records.append(int(records))
            batch_durations.append(float(duration))

        if sum(batch_records) != 30:
            raise ValueError(
                f"Invalid batch record count: {run_id}"
            )

        if any(value <= 0 for value in batch_durations):
            raise ValueError("Invalid batch duration")

        run_rows = [
            row for row in validation
            if row["run_id"] == run_id
        ]

        for row in run_rows:
            expected = expected_topics[row["topic"]]

            if (
                row["status"] != "PASS"
                or int(row["expected_records"]) != expected
                or int(row["actual_records"]) != expected
                or int(row["unique_ids"]) != expected
            ):
                raise ValueError(
                    f"Pipeline validation failed: {run_id}"
                )

            for field in (
                "missing_ids",
                "duplicate_ids",
                "unexpected_ids",
                "invalid_records",
            ):
                if int(row[field]) != 0:
                    raise ValueError(
                        f"Invalid {field}: {run_id}"
                    )

        topic_counts = {
            row["topic"]: int(row["actual_records"])
            for row in run_rows
        }

        detector_lines = [
            line for line in detector_log.splitlines()
            if f"{run_id}-" in line
        ]

        archiver_lines = [
            line for line in archiver_log.splitlines()
            if f"Archived: {run_id}-" in line
        ]

        dss_lines = [
            line for line in dss_log.splitlines()
            if f"{run_id}-" in line
        ]

        expected_ids = {
            f"{run_id}-{i:06d}"
            for i in range(1, 31)
        }

        for lines in (
            detector_lines,
            archiver_lines,
            dss_lines
        ):
            ids = [
                re.search(
                    rf"{run_id}-\d{{6}}", line
                ).group()
                for line in lines
            ]

            if len(ids) != 30 or set(ids) != expected_ids:
                raise ValueError(
                    f"Log event mismatch: {run_id}"
                )

        p_wave_true = sum(
            "P-wave: True" in line
            for line in detector_lines
        )

        p_wave_false = sum(
            "P-wave: False" in line
            for line in detector_lines
        )

        medium_alerts = sum(
            "Level: MEDIUM" in line
            for line in dss_lines
        )

        normal_decisions = sum(
            "Decision: NORMAL" in line
            for line in dss_lines
        )

        if (
            p_wave_true != 15
            or p_wave_false != 15
            or medium_alerts != 15
            or normal_decisions != 15
        ):
            raise ValueError(
                f"Detection or decision mismatch: {run_id}"
            )

        total_duration = sum(batch_durations)

        summary.append({
            "run_id": run_id,
            "mode": mode,
            "workers": workers,
            "input_records": topic_counts["seismic_raw"],
            "detector_results": topic_counts["p_wave_results"],
            "p_wave_true": p_wave_true,
            "p_wave_false": p_wave_false,
            "archived_records": len(archiver_lines),
            "archive_confirmations": topic_counts["archive_events"],
            "alert_records": topic_counts["alerts"],
            "medium_alerts": medium_alerts,
            "normal_decisions": normal_decisions,
            "batch_count": len(batches),
            "first_batch_records": batch_records[0],
            "first_batch_duration_ms": round(
                batch_durations[0], 3
            ),
            "remaining_batch_records": sum(
                batch_records[1:]
            ),
            "remaining_batch_duration_ms": round(
                sum(batch_durations[1:]), 3
            ),
            "total_batch_duration_ms": round(
                total_duration, 3
            ),
            "mean_batch_duration_ms": round(
                statistics.mean(batch_durations), 3
            ),
            "first_batch_time_share_percent": round(
                batch_durations[0] / total_duration * 100, 2
            ),
            "validation_cases": len(run_rows),
            "validated_topic_records": sum(
                topic_counts.values()
            ),
            "missing_records": 0,
            "duplicate_records": 0,
            "unexpected_records": 0,
            "invalid_records": 0,
            "status": "PASS",
        })

    return summary


# ============================================================
# 3. RESOURCE SUMMARY
# ============================================================

def memory_to_mib(value):
    match = re.fullmatch(
        r"([\d.]+)(B|KiB|MiB|GiB)",
        value
    )

    if not match:
        raise ValueError(
            f"Unsupported memory value: {value}"
        )

    amount = float(match.group(1))
    unit = match.group(2)

    factors = {
        "B": 1 / 1048576,
        "KiB": 1 / 1024,
        "MiB": 1,
        "GiB": 1024,
    }

    return amount * factors[unit]


def parse_detector_stats(filename):
    lines = read_log(filename).splitlines()

    for line in lines:
        parts = line.split()

        if (
            len(parts) >= 8
            and parts[1] == "eews-services-detector-1"
        ):
            return {
                "cpu_percent": float(
                    parts[2].rstrip("%")
                ),
                "memory_mib": memory_to_mib(parts[3]),
                "memory_percent": float(
                    parts[6].rstrip("%")
                ),
                "pids": int(parts[-1]),
            }

    raise ValueError(
        f"Detector statistics not found: {filename}"
    )


def summarize_resources():
    sources = [
        (
            "MPSEQ01", "sequential", 0,
            "before_processing",
            "mp_sequential_idle_resources.log"
        ),
        (
            "MPWORKER02", "multiprocessing", 2,
            "before_processing",
            "mpworker02_idle_resources.log"
        ),
        (
            "MPWORKER02", "multiprocessing", 2,
            "after_processing",
            "mpworker02_after_processing_resources.log"
        ),
        (
            "MPWORKER04", "multiprocessing", 4,
            "before_processing",
            "mpworker04_idle_resources.log"
        ),
        (
            "MPWORKER04", "multiprocessing", 4,
            "after_processing",
            "mpworker04_after_processing_resources.log"
        ),
        (
            "RESTORED", "sequential", 0,
            "after_restore",
            "after_mp_restore_resources.log"
        ),
    ]

    summary = []

    for run_id, mode, workers, phase, filename in sources:
        stats = parse_detector_stats(filename)

        summary.append({
            "run_id": run_id,
            "mode": mode,
            "workers": workers,
            "measurement_phase": phase,
            "cpu_percent": stats["cpu_percent"],
            "memory_mib": round(stats["memory_mib"], 3),
            "memory_percent": stats["memory_percent"],
            "pids": stats["pids"],
            "measurement_type": "snapshot",
            "source_file": filename,
        })

    return summary


# ============================================================
# 4. FINAL SUMMARY
# ============================================================

def print_final_summary(benchmark, pipeline, resources):
    print()
    print("=" * 65)
    print("MULTIPROCESSING BENCHMARK SUMMARY")
    print("=" * 65)

    for row in benchmark:
        print(
            f"Mode: {row['mode']} | "
            f"Workers: {row['workers']}"
        )
        print(
            f"Mean duration: {row['mean_duration_ms']} ms"
        )
        print(
            f"Throughput: {row['throughput_msg_s']} msg/s"
        )
        print(f"Speedup: {row['speedup']}")
        print(
            f"Throughput change: "
            f"{row['throughput_change_percent']}%"
        )
        print(
            f"Identical runs: "
            f"{row['identical_result_runs']}/"
            f"{row['repetitions']}"
        )
        print("-" * 65)

    print()
    print("=" * 65)
    print("PIPELINE VALIDATION SUMMARY")
    print("=" * 65)

    for row in pipeline:
        print(f"Run ID: {row['run_id']}")
        print(f"Input records: {row['input_records']}")
        print(f"Batch count: {row['batch_count']}")
        print(
            f"Total batch duration: "
            f"{row['total_batch_duration_ms']} ms"
        )
        print(
            f"First batch duration: "
            f"{row['first_batch_duration_ms']} ms"
        )
        print(
            f"Validated topic records: "
            f"{row['validated_topic_records']}"
        )
        print(f"Status: {row['status']}")
        print("-" * 65)

    print(
        "Total input records:",
        sum(row["input_records"] for row in pipeline)
    )

    print(
        "Total validated topic records:",
        sum(
            row["validated_topic_records"]
            for row in pipeline
        )
    )

    print(
        "Passed validation cases:",
        sum(
            row["validation_cases"]
            for row in pipeline
        )
    )

    print()
    print("=" * 65)
    print("DETECTOR RESOURCE SNAPSHOTS")
    print("=" * 65)

    for row in resources:
        print(
            f"{row['run_id']} | "
            f"{row['measurement_phase']} | "
            f"CPU: {row['cpu_percent']}% | "
            f"RAM: {row['memory_mib']} MiB | "
            f"PIDS: {row['pids']}"
        )

    for run_id in ("MPWORKER02", "MPWORKER04"):
        before = next(
            row for row in resources
            if row["run_id"] == run_id
            and row["measurement_phase"] == "before_processing"
        )

        after = next(
            row for row in resources
            if row["run_id"] == run_id
            and row["measurement_phase"] == "after_processing"
        )

        increase = (
            after["memory_mib"] - before["memory_mib"]
        )

        increase_percent = (
            increase / before["memory_mib"] * 100
        )

        print(
            f"{run_id} RAM increase: "
            f"{increase:.2f} MiB "
            f"({increase_percent:.2f}%)"
        )

    print()
    print("=" * 65)
    print("LIMITATIONS")
    print("=" * 65)
    print("Benchmark: 3 repetitions per configuration.")
    print("Pipeline: 1 functional run per configuration.")
    print("Batch durations are not end-to-end latency.")
    print("Resource measurements are snapshots.")
    print("Sequential post-processing snapshot unavailable.")
    print("Exactly-once under failures is not established.")
    print("Multiprocessing speedup is not guaranteed.")
    print()
    print("Overall functional validation: PASS")
    print("Summary generation: PASS")


def main():
    print("=" * 65)
    print("EEWS - MULTIPROCESSING FINAL SUMMARY")
    print("=" * 65)

    benchmark = summarize_benchmark()
    pipeline = summarize_pipeline()
    resources = summarize_resources()

    write_csv(
        "multiprocessing_benchmark_summary.csv",
        benchmark
    )

    write_csv(
        "multiprocessing_pipeline_summary.csv",
        pipeline
    )

    write_csv(
        "multiprocessing_resource_summary.csv",
        resources
    )

    print_final_summary(
        benchmark,
        pipeline,
        resources
    )


if __name__ == "__main__":
    main()
