
import csv
import re

from pathlib import Path
from collections import Counter


# ==========================================
# CONFIGURATION
# ==========================================

ROOT_DIR = Path(__file__).resolve().parent.parent

RESULT_DIR = (
    ROOT_DIR / "experiments" / "offset_results"
)

LOG_DIR = RESULT_DIR / "logs"

SNAPSHOT_DIR = RESULT_DIR / "snapshots"

BASELINE_DIR = RESULT_DIR / "source_baseline"

CSV_FILE = (
    RESULT_DIR / "backward_compatibility_summary.csv"
)

LOG_FILE = (
    RESULT_DIR / "backward_compatibility_summary.log"
)

RESULTS = []


# ==========================================
# READ EVIDENCE
# ==========================================

def read_text(path):

    return path.read_text(
        encoding="utf-8-sig"
    )


# ==========================================
# RECORD CHECK RESULT
# ==========================================

def add_result(name, passed, detail):

    RESULTS.append({
        "check": name,
        "status": "PASS" if passed else "FAIL",
        "detail": detail
    })


# ==========================================
# CHECK UNIT TEST LOG
# ==========================================

def check_unit_test(filename, expected_count):

    content = read_text(
        LOG_DIR / filename
    )

    match = re.search(
        r"Ran (\d+) tests? in",
        content
    )

    actual_count = (
        int(match.group(1))
        if match else 0
    )

    passed = (
        actual_count == expected_count
        and re.search(
            r"^OK\s*$",
            content,
            re.MULTILINE
        ) is not None
        and "FAILED (" not in content
    )

    add_result(
        filename,
        passed,
        f"Tests: {actual_count}/{expected_count}"
    )


# ==========================================
# CHECK FILE COMPARISON LOG
# ==========================================

def check_comparison(filename):

    content = read_text(
        LOG_DIR / filename
    )

    passed = (
        "no differences encountered"
        in content.lower()
    )

    add_result(
        filename,
        passed,
        "No differences expected"
    )


# ==========================================
# CHECK COMPOSE SOURCE
# ==========================================

def check_compose_source():

    original = (
        BASELINE_DIR
        / "compose_before_offset_testing.yaml"
    )

    current = (
        ROOT_DIR / "services" / "compose.yaml"
    )

    add_result(
        "Compose source unchanged",
        original.read_bytes() == current.read_bytes(),
        "Binary comparison"
    )


# ==========================================
# CHECK RESOLVED COMPOSE
# ==========================================

def check_compose_config():

    original = read_text(
        SNAPSHOT_DIR
        / "initial_compose_config.yaml"
    )

    current = read_text(
        SNAPSHOT_DIR
        / "backward_compatibility_compose_config.yaml"
    )

    add_result(
        "Resolved Compose unchanged",
        original == current,
        "Initial and current snapshots"
    )


# ==========================================
# CHECK CONTAINER STATUS
# ==========================================

def parse_container_status(filename):

    content = read_text(
        SNAPSHOT_DIR / filename
    )

    containers = {}

    for line in content.splitlines():

        if not line.strip():
            continue

        name = line.split()[0].strip("/")

        status = re.search(
            r"Status=(\w+)",
            line
        )

        restart = re.search(
            r"RestartCount=(\d+)",
            line
        )

        oom = re.search(
            r"OOMKilled=(true|false)",
            line
        )

        if not all((status, restart, oom)):
            raise ValueError(
                f"Invalid container record: {line}"
            )

        if name in containers:
            raise ValueError(
                f"Duplicate container: {name}"
            )

        containers[name] = {
            "status": status.group(1),
            "restart": int(restart.group(1)),
            "oom": oom.group(1)
        }

    return containers


def check_containers():

    original = parse_container_status(
        "initial_container_status.log"
    )

    current = parse_container_status(
        "backward_compatibility_container_status.log"
    )

    expected_names = {
        "eews-kafka",
        "eews-services-detector-1",
        "eews-services-archiver-1",
        "eews-services-dss-1"
    }

    passed = (
        set(original) == expected_names
        and set(current) == expected_names
        and original == current
        and all(
            item["status"] == "running"
            and item["oom"] == "false"
            for item in current.values()
        )
    )

    add_result(
        "Main container status",
        passed,
        f"Containers: {len(current)}/4"
    )


# ==========================================
# CHECK CONSUMER GROUP STATES
# ==========================================

def check_group_states():

    content = read_text(
        SNAPSHOT_DIR
        / "backward_compatibility_group_states.log"
    )

    expected_groups = {
        "p_wave_detector_live_test",
        "archiver_group",
        "dss_group"
    }

    groups = {}

    for line in content.splitlines():

        parts = line.split()

        if not parts:
            continue

        if parts[0] == "GROUP":
            continue

        if parts[0] in groups:
            raise ValueError(
                f"Duplicate group: {parts[0]}"
            )

        groups[parts[0]] = (
            parts[-2],
            parts[-1]
        )

    passed = (
        set(groups) == expected_groups
        and all(
            state == ("Stable", "1")
            for state in groups.values()
        )
    )

    add_result(
        "Main consumer group states",
        passed,
        f"Groups: {len(groups)}/3"
    )


# ==========================================
# PARSE COMMITTED OFFSETS
# ==========================================

def parse_offsets(filename):

    content = read_text(
        SNAPSHOT_DIR / filename
    )

    offsets = {}

    for line in content.splitlines():

        parts = line.split()

        if not parts:
            continue

        if parts[0] == "GROUP":
            continue

        if len(parts) < 6:
            raise ValueError(
                f"Invalid offset record: {line}"
            )

        group = parts[0]
        topic = parts[1]
        partition = int(parts[2])

        key = (group, topic, partition)

        if key in offsets:
            raise ValueError(
                f"Duplicate offset record: {key}"
            )

        offsets[key] = (
            int(parts[3]),
            int(parts[4]),
            int(parts[5])
        )

    return offsets


# ==========================================
# CHECK MAIN OFFSETS
# ==========================================

def check_main_offsets():

    original = parse_offsets(
        "initial_offsets.log"
    )

    current = parse_offsets(
        "backward_compatibility_offsets.log"
    )

    expected_keys = {
        (group, topic, partition)
        for group, topic in (
            (
                "p_wave_detector_live_test",
                "seismic_raw"
            ),
            (
                "archiver_group",
                "seismic_raw"
            ),
            (
                "dss_group",
                "p_wave_results"
            )
        )
        for partition in range(3)
    }

    passed = (
        set(original) == expected_keys
        and set(current) == expected_keys
        and original == current
        and all(
            committed == end and lag == 0
            for committed, end, lag
            in current.values()
        )
    )

    total_lag = sum(
        value[2]
        for value in current.values()
    )

    add_result(
        "Main committed offsets",
        passed,
        f"Records: {len(current)}/9; "
        f"Total lag: {total_lag}"
    )


# ==========================================
# CHECK TOPIC LIST
# ==========================================

def check_topics():

    content = read_text(
        SNAPSHOT_DIR
        / "backward_compatibility_topics.log"
    )

    actual = [
        line.strip()
        for line in content.splitlines()
        if line.strip()
    ]

    expected = {
        "__consumer_offsets",
        "seismic_raw",
        "p_wave_results",
        "archive_events",
        "alerts",
        "offset_test_seismic_raw",
        "offset_test_p_wave_results",
        "offset_test_archive_events",
        "offset_test_alerts"
    }

    passed = (
        len(actual) == 9
        and set(actual) == expected
    )

    add_result(
        "Kafka topic list",
        passed,
        f"Topics: {len(actual)}/9"
    )


# ==========================================
# CHECK TEST TOPIC OFFSETS
# ==========================================

def check_test_topic_offsets():

    original = read_text(
        SNAPSHOT_DIR
        / "test_topics_latest_offsets.log"
    )

    current = read_text(
        SNAPSHOT_DIR
        / "backward_compatibility_test_topic_offsets.log"
    )

    actual = [
        line.strip()
        for line in current.splitlines()
        if line.strip()
    ]

    expected = {
        f"{topic}:{partition}:0"
        for topic, partitions in (
            ("offset_test_seismic_raw", 3),
            ("offset_test_p_wave_results", 3),
            ("offset_test_archive_events", 1),
            ("offset_test_alerts", 1)
        )
        for partition in range(partitions)
    }

    passed = (
        len(actual) == 8
        and set(actual) == expected
        and original == current
    )

    add_result(
        "Test topic offsets",
        passed,
        f"Partitions: {len(actual)}/8; "
        "Expected end offsets: 0"
    )


# ==========================================
# SAFE CHECK EXECUTION
# ==========================================

def run_check(name, function, *args):

    try:
        function(*args)

    except Exception as error:

        add_result(
            name,
            False,
            str(error)
        )


# ==========================================
# SAVE RESULTS
# ==========================================

def save_results():

    with CSV_FILE.open(
        "w",
        encoding="utf-8-sig",
        newline=""
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=[
                "check",
                "status",
                "detail"
            ]
        )

        writer.writeheader()

        writer.writerows(RESULTS)

    counts = Counter(
        item["status"]
        for item in RESULTS
    )

    lines = [
        "=" * 65,
        "EEWS - BACKWARD COMPATIBILITY SUMMARY",
        "=" * 65,
        ""
    ]

    for index, item in enumerate(
        RESULTS,
        start=1
    ):

        lines.append(
            f"{index:02d}. "
            f"[{item['status']}] "
            f"{item['check']}"
        )

        lines.append(
            f"    {item['detail']}"
        )

    overall = (
        "PASS"
        if counts["FAIL"] == 0
        else "FAIL"
    )

    lines.extend([
        "",
        "=" * 65,
        f"Total checks: {len(RESULTS)}",
        f"Passed: {counts['PASS']}",
        f"Failed: {counts['FAIL']}",
        f"Overall: {overall}",
        "=" * 65,
        "",
        "LIMITATIONS",
        "- Unit test logs are stored evidence.",
        "- No live Kafka connection is performed.",
        "- Container IDs are not compared by this script.",
        "- New Docker images have not been tested.",
        "- Exactly-once delivery is not established."
    ])

    report = "\n".join(lines)

    LOG_FILE.write_text(
        report + "\n",
        encoding="utf-8"
    )

    print(report)

    print()
    print("CSV:", CSV_FILE)
    print("LOG:", LOG_FILE)

    return counts["FAIL"] == 0


# ==========================================
# MAIN
# ==========================================

def main():

    RESULTS.clear()

    test_logs = (
        ("consumer_configuration_test.log", 8),
        ("detector_batch_regression.log", 10),
        ("archiver_consumer_regression.log", 12),
        ("dss_consumer_regression.log", 16)
    )

    for filename, count in test_logs:

        run_check(
            filename,
            check_unit_test,
            filename,
            count
        )

    comparison_logs = (
        "storage_writer_comparison.log",
        "compose_source_comparison.log",
        "compose_config_comparison.log"
    )

    for filename in comparison_logs:

        run_check(
            filename,
            check_comparison,
            filename
        )

    checks = (
        ("Compose source", check_compose_source),
        ("Compose config", check_compose_config),
        ("Container status", check_containers),
        ("Consumer groups", check_group_states),
        ("Main offsets", check_main_offsets),
        ("Topic list", check_topics),
        ("Test offsets", check_test_topic_offsets)
    )

    for name, function in checks:

        run_check(name, function)

    if not save_results():
        raise SystemExit(1)


if __name__ == "__main__":
    main()
