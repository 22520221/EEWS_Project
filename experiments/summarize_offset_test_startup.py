import csv
import json
import math
import re
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[1]
RESULT_DIR = ROOT_DIR / "experiments" / "offset_results"
SNAPSHOT_DIR = RESULT_DIR / "snapshots"
LOG_DIR = RESULT_DIR / "logs"

CSV_PATH = RESULT_DIR / "offset_test_startup_summary.csv"
LOG_PATH = RESULT_DIR / "offset_test_startup_summary.log"

MAIN_CONTAINERS = {
    "eews-kafka",
    "eews-services-detector-1",
    "eews-services-archiver-1",
    "eews-services-dss-1",
}

TEST_CONTAINERS = {
    "eews-offset-test-detector-1",
    "eews-offset-test-archiver-1",
    "eews-offset-test-dss-1",
}

MAIN_GROUPS = {
    "p_wave_detector_live_test": "seismic_raw",
    "archiver_group": "seismic_raw",
    "dss_group": "p_wave_results",
}

TEST_GROUPS = {
    "offset_test_detector_group": "offset_test_seismic_raw",
    "offset_test_archiver_group": "offset_test_seismic_raw",
    "offset_test_dss_group": "offset_test_p_wave_results",
}

MAIN_IMAGES = {
    "eews-services-detector-1":
        "sha256:7763d4edb86606d3919243b4b713fdc46affb612d9f7a37f072a55da3913749a",
    "eews-services-archiver-1":
        "sha256:6f2ba93a480cf3fd4118b06420763c4c03f4fc153f935b63cdd484d60cdf4660",
    "eews-services-dss-1":
        "sha256:558a9dbd1786a0636ba6fba0239a2031f06a59c233dd7a3df9a8fd6048325e0d",
}

TEST_IMAGES = {
    "eews-offset-test-detector-1":
        "sha256:49176f987b934002c303d266f890dc3acaee7f9548f6acbb5228c254daab5128",
    "eews-offset-test-archiver-1":
        "sha256:d4d7cf659f79fda1b3a726c8d7a1b0f122d1806bd029ed21a054088449501199",
    "eews-offset-test-dss-1":
        "sha256:116c3258c1f3cff946fbdf8646ebcc0611f1425274d1bb0c1323f08dc3b4dd97",
}

TEST_TAGS = {
    "eews-offset-test-detector-1": "eews-detector:offset-test",
    "eews-offset-test-archiver-1": "eews-archiver:offset-test",
    "eews-offset-test-dss-1": "eews-dss:offset-test",
}

GROUP_CONTAINER_MAPPING = {
    "offset_test_detector_group": "eews-offset-test-detector-1",
    "offset_test_archiver_group": "eews-offset-test-archiver-1",
    "offset_test_dss_group": "eews-offset-test-dss-1",
    "p_wave_detector_live_test": "eews-services-detector-1",
    "archiver_group": "eews-services-archiver-1",
    "dss_group": "eews-services-dss-1",
}

EXPECTED_ENVIRONMENTS = {
    "detector": [
        "broker:19092",
        "offset_test_seismic_raw",
        "offset_test_p_wave_results",
        "offset_test_detector_group",
        "earliest",
        "sequential",
        "2",
        "32",
        "100",
        "spawn",
    ],
    "archiver": [
        "broker:19092",
        "offset_test_seismic_raw",
        "offset_test_archive_events",
        "offset_test_archiver_group",
        "earliest",
        "/data/seismic",
    ],
    "dss": [
        "broker:19092",
        "offset_test_p_wave_results",
        "offset_test_alerts",
        "offset_test_dss_group",
        "earliest",
    ],
}

TEST_TOPICS = {
    "offset_test_seismic_raw": 3,
    "offset_test_p_wave_results": 3,
    "offset_test_archive_events": 1,
    "offset_test_alerts": 1,
}

RESULTS = []


# ============================================================
# COMMON HELPERS
# ============================================================

def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_text(filename):
    return (SNAPSHOT_DIR / filename).read_text(
        encoding="utf-8-sig"
    )


def read_lines(filename):
    return [
        line.strip()
        for line in read_text(filename).splitlines()
        if line.strip()
    ]


def read_json(filename):
    return json.loads(read_text(filename))


def table_rows(filename, header="GROUP"):
    return [
        line.split()
        for line in read_lines(filename)
        if line.split()[0] != header
    ]


def run_check(check_id, check_name, function):
    try:
        details = function()
        status = "PASS"
    except Exception as error:
        status = "FAIL"
        details = f"{type(error).__name__}: {error}"

    RESULTS.append({
        "check_id": check_id,
        "check_name": check_name,
        "status": status,
        "details": str(details),
    })

    print(f"[{status}] {check_id} - {check_name}")
    print(f"       {details}")


def parse_containers(filename, expected_names):
    result = {}

    for line in read_lines(filename):
        parts = line.split()
        name = parts[-1]

        if name not in expected_names:
            continue

        require(
            name not in result,
            f"Duplicate container: {name}"
        )

        result[name] = {
            "id": parts[0],
            "image": parts[1],
            "running": " Up " in line,
        }

    require(
        set(result) == expected_names,
        f"Unexpected container set in {filename}"
    )

    return result


def parse_inspect_states(filename, expected_names):
    result = {}

    for line in read_lines(filename):
        parts = line.split()
        name = parts[0].lstrip("/")

        require(
            name not in result,
            f"Duplicate container state: {name}"
        )

        values = {}

        for item in parts[1:]:
            key, value = item.split("=", 1)

            require(
                key not in values,
                f"Duplicate state field: {key}"
            )

            values[key] = value

        result[name] = values

    require(
        set(result) == expected_names,
        f"Unexpected container states in {filename}"
    )

    return result


def validate_running_state(name, state):
    require(
        state.get("Status") == "running",
        f"{name} is not running"
    )
    require(
        state.get("Running") == "true",
        f"{name} Running is not true"
    )
    require(
        state.get("OOMKilled") == "false",
        f"{name} has OOMKilled"
    )
    require(
        state.get("Error") == "",
        f"{name} has an error"
    )


# ============================================================
# C01 - MAIN CONTAINER ISOLATION
# ============================================================

def check_main_containers():
    before = parse_containers(
        "before_offset_test_start_containers.log",
        MAIN_CONTAINERS
    )

    after_start = parse_containers(
        "after_offset_test_start_containers.log",
        MAIN_CONTAINERS
    )

    after = parse_containers(
        "after_offset_test_isolation_containers.log",
        MAIN_CONTAINERS
    )

    require(
        before == after_start == after,
        "Main container IDs or image tags changed"
    )

    require(
        all(item["running"] for item in after.values()),
        "Main container is not running"
    )

    states = parse_inspect_states(
        "after_offset_test_isolation_main_states.log",
        MAIN_CONTAINERS
    )

    for name, state in states.items():
        validate_running_state(name, state)

    return "4/4 main containers unchanged and running"


# ============================================================
# C02 - TEST CONTAINER STARTUP
# ============================================================

def check_test_containers():
    startup = parse_containers(
        "after_offset_test_start_containers.log",
        TEST_CONTAINERS
    )

    final = parse_containers(
        "after_offset_test_isolation_containers.log",
        TEST_CONTAINERS
    )

    require(
        startup == final,
        "Test containers changed after startup"
    )

    for name, item in final.items():
        require(
            item["running"],
            f"{name} is not running"
        )
        require(
            item["image"] == TEST_TAGS[name],
            f"Unexpected image tag: {name}"
        )

    return "3/3 test containers started and remained running"


# ============================================================
# C03 - TEST CONTAINER STATE
# ============================================================

def check_test_states():
    states = parse_inspect_states(
        "after_offset_test_isolation_test_states.log",
        TEST_CONTAINERS
    )

    for name, state in states.items():
        validate_running_state(name, state)

        require(
            state.get("RestartCount") == "0",
            f"{name} has restarted"
        )

    for module in EXPECTED_ENVIRONMENTS:
        state = read_json(
            f"offset_test_{module}_state.json"
        )

        require(
            state.get("Status") == "running",
            f"{module} startup state invalid"
        )
        require(
            state.get("Running") is True,
            f"{module} startup Running invalid"
        )
        require(
            state.get("OOMKilled") is False,
            f"{module} startup OOMKilled"
        )
        require(
            state.get("ExitCode") == 0,
            f"{module} startup ExitCode invalid"
        )
        require(
            state.get("Error") == "",
            f"{module} startup error"
        )

        for field in ("Paused", "Restarting", "Dead"):
            require(
                state.get(field) is False,
                f"{module} startup {field} invalid"
            )

    return "3/3 test containers healthy; restart count zero"


# ============================================================
# C04 - MAIN IMAGE ISOLATION
# ============================================================

def check_main_images():
    rows = [
        line.split()
        for line in read_lines(
            "after_offset_test_isolation_main_images.log"
        )
    ]

    require(len(rows) == 3, "Expected three main images")

    require(
        all(len(row) == 2 for row in rows),
        "Invalid main image row"
    )

    actual = {
        row[0].lstrip("/"): row[1]
        for row in rows
    }

    require(
        actual == MAIN_IMAGES,
        "Main image IDs changed"
    )

    return "3/3 main image IDs unchanged"


# ============================================================
# C05 - TEST IMAGE VALIDATION
# ============================================================

def check_test_images():
    states = parse_inspect_states(
        "after_offset_test_isolation_test_states.log",
        TEST_CONTAINERS
    )

    for name, expected in TEST_IMAGES.items():
        require(
            states[name].get("Image") == expected,
            f"Incorrect test image: {name}"
        )

    require(
        not set(TEST_IMAGES.values())
        & set(MAIN_IMAGES.values()),
        "Main and test image IDs overlap"
    )

    return "3/3 test image IDs match the build evidence"


# ============================================================
# C06 - STARTUP LOG VALIDATION
# ============================================================

def check_startup_logs():
    error_pattern = re.compile(
        r"Traceback|ModuleNotFoundError|"
        r"NoBrokersAvailable|ConnectionError|"
        r"PermissionError|ValueError|\bERROR\b",
        re.IGNORECASE
    )

    warnings = 0

    for module, expected in EXPECTED_ENVIRONMENTS.items():
        path = LOG_DIR / f"offset_test_{module}_startup.log"
        text = path.read_text(encoding="utf-8-sig")

        require(
            bool(text.strip()),
            f"Empty startup log: {module}"
        )

        require(
            not error_pattern.search(text),
            f"Error detected in {module} startup log"
        )

        for value in expected[:5]:
            require(
                value in text,
                f"{module} startup log missing {value}"
            )

        require(
            "da ket noi Kafka" in text,
            f"{module} Kafka connection not confirmed"
        )

        warnings += text.count("DeprecationWarning")

    return (
        "3/3 startup logs validated; "
        f"DeprecationWarning count={warnings}"
    )


# ============================================================
# C07-C09 - RUNTIME ENVIRONMENT
# ============================================================

def check_environment(module):
    actual = read_lines(
        f"offset_test_{module}_environment.log"
    )

    require(
        actual == EXPECTED_ENVIRONMENTS[module],
        f"Unexpected {module} environment values"
    )

    return (
        f"{module}: {len(actual)}/{len(actual)} "
        "environment values matched"
    )


# ============================================================
# C10 - TEST STORAGE ISOLATION
# ============================================================

def get_storage_mount(filename):
    mounts = read_json(filename)

    selected = [
        mount for mount in mounts
        if mount.get("Destination") == "/data/seismic"
    ]

    require(
        len(selected) == 1,
        f"Expected one storage mount in {filename}"
    )

    mount = selected[0]

    require(
        mount.get("Type") == "bind",
        "Storage mount is not a bind mount"
    )
    require(
        mount.get("RW") is True,
        "Storage mount is not writable"
    )

    return mount


def normalize_mount_path(value):
    return value.replace("\\", "/").rstrip("/").casefold()


def check_test_storage():
    main = get_storage_mount(
        "before_offset_test_start_archiver_mount.json"
    )

    test = get_storage_mount(
        "after_offset_test_start_test_archiver_mount.json"
    )

    main_path = normalize_mount_path(main["Source"])
    test_path = normalize_mount_path(test["Source"])

    require(
        main_path != test_path,
        "Main and test storage paths are identical"
    )

    require(
        not main_path.startswith(test_path + "/")
        and not test_path.startswith(main_path + "/"),
        "Main and test storage paths are nested"
    )

    require(
        main_path.endswith(
            "/experiments/scaling_results/docker_storage"
        ),
        "Unexpected main storage path"
    )

    require(
        test_path.endswith(
            "/experiments/offset_results/storage"
        ),
        "Unexpected test storage path"
    )

    return "Separate writable bind mounts verified"


# ============================================================
# C11 - CONSUMER GROUP ISOLATION
# ============================================================

def check_group_isolation():
    before = read_lines(
        "before_offset_test_start_groups.log"
    )

    after = read_lines(
        "after_offset_test_start_groups.log"
    )

    require(
        len(before) == len(set(before)) == 11,
        "Expected 11 original consumer groups"
    )

    require(
        len(after) == len(set(after)) == 14,
        "Expected 14 consumer groups after startup"
    )

    before_set = set(before)
    after_set = set(after)

    require(
        after_set - before_set == set(TEST_GROUPS),
        "Unexpected added consumer groups"
    )

    require(
        not before_set - after_set,
        "Original consumer groups were removed"
    )

    require(
        set(MAIN_GROUPS).issubset(before_set),
        "Main consumer groups missing"
    )

    return "11 -> 14 groups; exactly 3 added; none removed"


# ============================================================
# C12 - CONSUMER GROUP STATES
# ============================================================

def validate_group_states(filename, groups):
    rows = table_rows(filename)

    require(
        len(rows) == len(groups),
        f"Unexpected state row count: {filename}"
    )

    require(
        {row[0] for row in rows} == set(groups),
        f"Unexpected group names: {filename}"
    )

    for row in rows:
        require(
            len(row) >= 3,
            "Invalid group state row"
        )

        require(
            row[-2:] == ["Stable", "1"],
            f"Group is not Stable with one member: {row[0]}"
        )


def check_group_states():
    validate_group_states(
        "offset_test_group_states.log",
        TEST_GROUPS
    )

    validate_group_states(
        "after_offset_test_start_main_group_states.log",
        MAIN_GROUPS
    )

    return "6/6 consumer groups Stable; one member per group"


# ============================================================
# C13 - PARTITION ASSIGNMENT
# ============================================================

def parse_assignments(filename, groups):
    rows = table_rows(filename)

    require(
        len(rows) == len(groups),
        f"Unexpected assignment row count: {filename}"
    )

    require(
        {row[0] for row in rows} == set(groups),
        f"Unexpected assignment groups: {filename}"
    )

    result = {}

    for row in rows:
        require(
            len(row) == 9,
            f"Invalid assignment row: {row}"
        )

        require(
            row[4] == "3",
            f"Unexpected partition count: {row[0]}"
        )

        topic, partitions = row[6].split(":", 1)

        require(
            topic == groups[row[0]],
            f"Unexpected assigned topic: {row[0]}"
        )

        require(
            sorted(partitions.split(",")) == ["0", "1", "2"],
            f"Unexpected partitions: {row[0]}"
        )

        result[row[0]] = {
            "host": row[2].lstrip("/"),
            "topic": topic,
            "partitions": partitions,
        }

    return result


def check_assignments():
    parse_assignments(
        "offset_test_group_assignments.log",
        TEST_GROUPS
    )

    parse_assignments(
        "after_offset_test_start_main_group_assignments.log",
        MAIN_GROUPS
    )

    return "9/9 test and 9/9 main assignments correct"


# ============================================================
# C14 - CONSUMER HOST VALIDATION
# ============================================================

def check_consumer_hosts():
    network = read_json(
        "after_offset_test_start_network.json"
    )

    require(
        isinstance(network, list) and len(network) == 1,
        "Unexpected Docker network structure"
    )

    require(
        network[0].get("Name") == "kafka_default",
        "Unexpected Docker network name"
    )

    ips = {
        item["Name"]: item["IPv4Address"].split("/")[0]
        for item in network[0]["Containers"].values()
    }

    require(
        (MAIN_CONTAINERS | TEST_CONTAINERS).issubset(ips),
        "Expected containers missing from network"
    )

    assignments = parse_assignments(
        "offset_test_group_assignments.log",
        TEST_GROUPS
    )

    assignments.update(
        parse_assignments(
            "after_offset_test_start_main_group_assignments.log",
            MAIN_GROUPS
        )
    )

    for group, container in GROUP_CONTAINER_MAPPING.items():
        require(
            assignments[group]["host"] == ips[container],
            f"Consumer host mismatch: {group}"
        )

    return "6/6 Kafka consumer hosts match Docker container IPs"


# ============================================================
# C15 - TEST TOPIC OFFSETS
# ============================================================

def check_test_topic_offsets():
    expected = {
        f"{topic}:{partition}:0"
        for topic, count in TEST_TOPICS.items()
        for partition in range(count)
    }

    filenames = [
        "before_offset_test_start_test_topic_offsets.log",
        "after_offset_test_start_test_topic_earliest_offsets.log",
        "after_offset_test_start_test_topic_offsets.log",
    ]

    for filename in filenames:
        rows = read_lines(filename)

        require(
            len(rows) == 8 and set(rows) == expected,
            f"Unexpected test topic offsets: {filename}"
        )

    return "8/8 test partitions have earliest/latest offset zero"


# ============================================================
# C16 - INITIAL TEST CONSUMER OFFSETS
# ============================================================

def parse_offsets(filename, groups):
    rows = table_rows(filename)

    expected = {
        (group, topic, str(partition))
        for group, topic in groups.items()
        for partition in range(3)
    }

    require(
        len(rows) == len(expected),
        f"Unexpected offset row count: {filename}"
    )

    require(
        all(len(row) == 9 for row in rows),
        f"Invalid offset row: {filename}"
    )

    require(
        {tuple(row[:3]) for row in rows} == expected,
        f"Unexpected group/topic/partition: {filename}"
    )

    return {
        tuple(row[:3]): tuple(row[3:6])
        for row in rows
    }


def check_test_consumer_offsets():
    offsets = parse_offsets(
        "offset_test_initial_group_offsets.log",
        TEST_GROUPS
    )

    require(
        all(value == ("-", "0", "-")
            for value in offsets.values()),
        "Unexpected initial test consumer offsets"
    )

    return (
        "9/9 uncommitted offsets; "
        "log end zero; consumer lag undefined"
    )


# ============================================================
# C17 - MAIN CONSUMER OFFSETS
# ============================================================

def check_main_offsets():
    before = parse_offsets(
        "before_offset_test_start_main_offsets.log",
        MAIN_GROUPS
    )

    after = parse_offsets(
        "after_offset_test_isolation_main_offsets.log",
        MAIN_GROUPS
    )

    require(
        before == after,
        "Main consumer offsets changed"
    )

    for key, value in after.items():
        current, end, lag = value

        require(
            current.isdigit()
            and current == end
            and lag == "0",
            f"Unexpected main offset or lag: {key}"
        )

    return "9/9 main offsets unchanged; lag zero"


# ============================================================
# C18 - MAIN STORAGE INTEGRITY
# ============================================================

def parse_sha256(filename):
    result = {}

    for line in read_lines(filename):
        digest, path = line.split(maxsplit=1)

        require(
            re.fullmatch(r"[0-9a-fA-F]{64}", digest),
            f"Invalid SHA-256: {filename}"
        )

        require(
            path not in result,
            f"Duplicate storage path: {path}"
        )

        result[path] = digest.lower()

    require(
        len(result) == 8,
        f"Expected eight storage files: {filename}"
    )

    return result


def check_main_storage():
    before = parse_sha256(
        "before_offset_test_start_main_storage_sha256.log"
    )

    after_probe = parse_sha256(
        "after_offset_test_storage_probe_main_sha256.log"
    )

    after = parse_sha256(
        "after_offset_test_isolation_main_storage_sha256.log"
    )

    require(
        before == after_probe == after,
        "Main storage SHA-256 changed"
    )

    require(
        read_json(
            "before_offset_test_start_archiver_mount.json"
        ) == read_json(
            "after_offset_test_isolation_main_archiver_mount.json"
        ),
        "Main Archiver mount changed"
    )

    return "8/8 SHA-256 unchanged; main bind mount unchanged"


# ============================================================
# C19 - MAIN COMPOSE CONFIGURATION
# ============================================================

def check_main_compose():
    before = read_text(
        "before_offset_test_build_main_config.yaml"
    )

    after = read_text(
        "after_offset_test_isolation_main_config.yaml"
    )

    require(
        bool(before.strip()),
        "Empty main Compose baseline"
    )

    require(
        before == after,
        "Resolved main Compose configuration changed"
    )

    return "Resolved main Compose configuration unchanged"


# ============================================================
# C20 - RESOURCE SUMMARY
# ============================================================

def memory_to_mib(value):
    match = re.fullmatch(
        r"(\d+(?:\.\d+)?)(B|KiB|MiB|GiB|TiB)",
        value
    )

    require(
        match is not None,
        f"Invalid memory value: {value}"
    )

    number = float(match.group(1))

    factors = {
        "B": 1 / (1024 ** 2),
        "KiB": 1 / 1024,
        "MiB": 1,
        "GiB": 1024,
        "TiB": 1024 ** 2,
    }

    return number * factors[match.group(2)]


def parse_resources(filename, expected_names):
    result = {}

    for line in read_lines(filename):
        if line.startswith("CONTAINER ID"):
            continue

        parts = line.split()

        require(
            len(parts) >= 8,
            f"Invalid resource row: {line}"
        )

        name = parts[1]

        require(
            name not in result,
            f"Duplicate resource row: {name}"
        )

        cpu = float(parts[2].rstrip("%"))
        memory = memory_to_mib(parts[3])
        pids = int(parts[-1])

        require(
            math.isfinite(cpu) and cpu >= 0,
            f"Invalid CPU value: {name}"
        )

        require(
            math.isfinite(memory) and memory >= 0,
            f"Invalid memory value: {name}"
        )

        require(
            pids > 0,
            f"Invalid PIDS value: {name}"
        )

        result[name] = {
            "cpu": cpu,
            "memory": memory,
            "pids": pids,
        }

    require(
        set(result) == expected_names,
        f"Unexpected resource containers: {filename}"
    )

    return result


def resource_totals(resources, names):
    return {
        key: sum(resources[name][key] for name in names)
        for key in ("cpu", "memory", "pids")
    }


def check_resources():
    before = parse_resources(
        "before_offset_test_start_resources.log",
        MAIN_CONTAINERS
    )

    after = parse_resources(
        "after_offset_test_isolation_resources.log",
        MAIN_CONTAINERS | TEST_CONTAINERS
    )

    before_total = resource_totals(
        before, MAIN_CONTAINERS
    )

    after_total = resource_totals(
        after, MAIN_CONTAINERS | TEST_CONTAINERS
    )

    test_total = resource_totals(
        after, TEST_CONTAINERS
    )

    return (
        f"CPU: {before_total['cpu']:.2f}% -> "
        f"{after_total['cpu']:.2f}%; "
        f"Memory: {before_total['memory']:.2f} -> "
        f"{after_total['memory']:.2f} MiB; "
        f"PIDS: {before_total['pids']} -> "
        f"{after_total['pids']}; "
        f"Test memory: {test_total['memory']:.2f} MiB"
    )


def build_resource_report():
    before = parse_resources(
        "before_offset_test_start_resources.log",
        MAIN_CONTAINERS
    )

    after = parse_resources(
        "after_offset_test_isolation_resources.log",
        MAIN_CONTAINERS | TEST_CONTAINERS
    )

    a = resource_totals(before, MAIN_CONTAINERS)
    b = resource_totals(
        after, MAIN_CONTAINERS | TEST_CONTAINERS
    )
    main = resource_totals(after, MAIN_CONTAINERS)
    test = resource_totals(after, TEST_CONTAINERS)

    memory_delta = b["memory"] - a["memory"]
    memory_growth = memory_delta / a["memory"] * 100

    return [
        "RESOURCE SUMMARY",
        "-" * 55,
        f"CPU before: {a['cpu']:.2f}%",
        f"CPU after: {b['cpu']:.2f}%",
        f"CPU difference: {b['cpu'] - a['cpu']:+.2f} percentage points",
        f"Main CPU after: {main['cpu']:.2f}%",
        f"Test CPU after: {test['cpu']:.2f}%",
        "",
        f"Memory before: {a['memory']:.2f} MiB",
        f"Memory after: {b['memory']:.2f} MiB",
        f"Memory difference: {memory_delta:+.2f} MiB",
        f"Memory growth: {memory_growth:.2f}%",
        f"Main memory after: {main['memory']:.2f} MiB",
        f"Test memory after: {test['memory']:.2f} MiB",
        "",
        f"PIDS before: {a['pids']}",
        f"PIDS after: {b['pids']}",
        f"PIDS difference: {b['pids'] - a['pids']:+d}",
        "",
        "Resource values are idle point-in-time snapshots.",
        "They are not workload benchmark averages.",
        "",
    ]


# ============================================================
# REPORT GENERATION
# ============================================================

def write_reports():
    RESULT_DIR.mkdir(parents=True, exist_ok=True)

    with CSV_PATH.open(
        "w",
        newline="",
        encoding="utf-8-sig"
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=[
                "check_id",
                "check_name",
                "status",
                "details",
            ]
        )

        writer.writeheader()
        writer.writerows(RESULTS)

    passed = sum(
        item["status"] == "PASS"
        for item in RESULTS
    )

    failed = len(RESULTS) - passed
    overall = "PASS" if failed == 0 else "FAIL"

    lines = [
        "=" * 55,
        "EEWS - OFFSET TEST STARTUP SUMMARY",
        "=" * 55,
        "",
    ]

    for item in RESULTS:
        lines.append(
            f"[{item['status']}] "
            f"{item['check_id']} - {item['check_name']}"
        )
        lines.append(f"  {item['details']}")
        lines.append("")

    try:
        lines.extend(build_resource_report())
    except Exception as error:
        lines.append(f"Resource report unavailable: {error}")
        lines.append("")

    lines.extend([
        "LIMITATIONS",
        "-" * 55,
        "Validation is based on saved snapshots.",
        "Main and test environments share Kafka and Docker.",
        "No fault recovery or exactly-once guarantee is established.",
        "No workload performance guarantee is established.",
        "Main archive_events and alerts offsets were not compared.",
        "No immediate pre-start restart-count snapshot is available.",
        "Bind mount checks do not establish storage durability.",
        "",
        "=" * 55,
        "FINAL VALIDATION",
        "=" * 55,
        f"Total checks: {len(RESULTS)}",
        f"Passed: {passed}",
        f"Failed: {failed}",
        f"Overall result: {overall}",
        "",
    ])

    LOG_PATH.write_text(
        "\n".join(lines),
        encoding="utf-8"
    )

    print()
    print("=" * 55)
    print("FINAL VALIDATION")
    print("=" * 55)
    print(f"Total checks: {len(RESULTS)}")
    print(f"Passed: {passed}")
    print(f"Failed: {failed}")
    print(f"Overall result: {overall}")
    print()
    print(f"CSV: {CSV_PATH}")
    print(f"LOG: {LOG_PATH}")

    return 0 if failed == 0 else 1


def main():
    RESULTS.clear()

    print("=" * 55)
    print("EEWS - OFFSET TEST STARTUP SUMMARY")
    print("=" * 55)

    checks = [
        ("C01", "Main container isolation",
         check_main_containers),

        ("C02", "Test container startup",
         check_test_containers),

        ("C03", "Test container state",
         check_test_states),

        ("C04", "Main image isolation",
         check_main_images),

        ("C05", "Test image validation",
         check_test_images),

        ("C06", "Startup log validation",
         check_startup_logs),

        ("C07", "Detector environment",
         lambda: check_environment("detector")),

        ("C08", "Archiver environment",
         lambda: check_environment("archiver")),

        ("C09", "DSS environment",
         lambda: check_environment("dss")),

        ("C10", "Test storage isolation",
         check_test_storage),

        ("C11", "Consumer group isolation",
         check_group_isolation),

        ("C12", "Consumer group states",
         check_group_states),

        ("C13", "Partition assignment",
         check_assignments),

        ("C14", "Consumer host validation",
         check_consumer_hosts),

        ("C15", "Test topic offsets",
         check_test_topic_offsets),

        ("C16", "Initial test consumer offsets",
         check_test_consumer_offsets),

        ("C17", "Main consumer offsets",
         check_main_offsets),

        ("C18", "Main storage integrity",
         check_main_storage),

        ("C19", "Main Compose configuration",
         check_main_compose),

        ("C20", "Resource summary",
         check_resources),
    ]

    for check_id, name, function in checks:
        run_check(check_id, name, function)

    return write_reports()


if __name__ == "__main__":
    raise SystemExit(main())
