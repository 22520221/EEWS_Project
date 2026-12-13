import csv
import json
import sys
from pathlib import Path


# =====================================================
# PATH CONFIGURATION
# =====================================================

ROOT_DIR = Path(__file__).resolve().parents[1]

RESULT_DIR = ROOT_DIR / "experiments" / "offset_results"

SNAPSHOT_DIR = RESULT_DIR / "snapshots"

LOG_DIR = RESULT_DIR / "logs"

CSV_PATH = RESULT_DIR / "offset_test_build_summary.csv"

LOG_PATH = RESULT_DIR / "offset_test_build_summary.log"


MAIN_IMAGES = [
    "eews-detector:2.0",
    "eews-archiver:1.0",
    "eews-dss:1.0"
]

TEST_IMAGES = [
    "eews-detector:offset-test",
    "eews-archiver:offset-test",
    "eews-dss:offset-test"
]

MAIN_CONTAINERS = [
    "eews-kafka",
    "eews-services-detector-1",
    "eews-services-archiver-1",
    "eews-services-dss-1"
]

MAIN_GROUPS = {
    "p_wave_detector_live_test": "seismic_raw",
    "archiver_group": "seismic_raw",
    "dss_group": "p_wave_results"
}

TEST_TOPICS = {
    "offset_test_seismic_raw": 3,
    "offset_test_p_wave_results": 3,
    "offset_test_archive_events": 1,
    "offset_test_alerts": 1
}


# =====================================================
# HELPER FUNCTIONS
# =====================================================

def read_text(path):

    return path.read_text(
        encoding="utf-8-sig"
    )


def read_lines(path):

    return [
        line.strip()
        for line in read_text(path).splitlines()
        if line.strip()
    ]


def read_snapshot(filename):

    return read_text(
        SNAPSHOT_DIR / filename
    )


def same_file_content(first, second):

    return (
        read_snapshot(first)
        == read_snapshot(second)
    )


def require(condition, message):

    if not condition:
        raise ValueError(message)


def parse_images(filename):
    import re
    from pathlib import Path

    snapshot_dir = (
        Path(__file__).resolve().parent
        / "offset_results"
        / "snapshots"
    )

    file_path = snapshot_dir / filename

    images = {}

    for line in file_path.read_text(
        encoding="utf-8-sig"
    ).splitlines():

        parts = line.split()

        if not parts:
            continue

        # Bo qua dong tieu de
        if parts[0] == "REPOSITORY":
            continue

        if len(parts) < 3:
            continue

        repository = parts[0]
        tag = parts[1]
        image_id = parts[2]

        # Kiem tra SHA256 Image ID
        if not re.fullmatch(
            r"(?:sha256:)?[0-9a-fA-F]{64}",
            image_id
        ):
            continue

        # Chuan hoa Image ID
        image_id = image_id.lower()

        if not image_id.startswith("sha256:"):
            image_id = f"sha256:{image_id}"

        # Tao ten Image day du
        image_name = f"{repository}:{tag}"

        images[image_name] = image_id

    return images


def parse_containers(filename):

    containers = {}

    for line in read_lines(
        SNAPSHOT_DIR / filename
    ):

        parts = line.split()

        if len(parts) < 3:
            continue

        name = parts[-1]

        if name in MAIN_CONTAINERS:

            require(
                name not in containers,
                f"Duplicate container: {name}"
            )

            containers[name] = {
                "id": parts[0],
                "image": parts[1],
                "running": " Up " in line
            }

    return containers


def parse_main_offsets(filename):

    offsets = {}

    for line in read_lines(
        SNAPSHOT_DIR / filename
    ):

        parts = line.split()

        if not parts:
            continue

        if parts[0] not in MAIN_GROUPS:
            continue

        require(
            len(parts) >= 6,
            f"Invalid offset row: {line}"
        )

        group = parts[0]
        topic = parts[1]
        partition = int(parts[2])

        require(
            topic == MAIN_GROUPS[group],
            f"Unexpected topic: {topic}"
        )

        key = (
            group,
            topic,
            partition
        )

        require(
            key not in offsets,
            f"Duplicate offset: {key}"
        )

        offsets[key] = (
            int(parts[3]),
            int(parts[4]),
            int(parts[5])
        )

    return offsets


def parse_test_offsets(filename):

    offsets = {}

    for line in read_lines(
        SNAPSHOT_DIR / filename
    ):

        topic, partition, offset = line.rsplit(
            ":", 2
        )

        key = (
            topic,
            int(partition)
        )

        require(
            key not in offsets,
            f"Duplicate partition: {key}"
        )

        offsets[key] = int(offset)

    return offsets


# =====================================================
# VALIDATION FUNCTIONS
# =====================================================

def check_main_compose():

    require(
        same_file_content(
            "before_offset_test_build_main_config.yaml",
            "after_offset_test_build_main_config.yaml"
        ),
        "Main Compose configuration changed"
    )

    return "Main Compose configuration unchanged"


def check_main_images():

    before = parse_images(
        "before_offset_test_build_images.log"
    )

    after = parse_images(
        "after_offset_test_build_images.log"
    )

    for image in MAIN_IMAGES:

        require(
            image in before and image in after,
            f"Missing main image: {image}"
        )

        require(
            before[image] == after[image],
            f"Main image changed: {image}"
        )

    return "3/3 main image IDs unchanged"


def check_test_images():

    before = parse_images(
        "before_offset_test_build_images.log"
    )

    after = parse_images(
        "after_offset_test_build_images.log"
    )

    test_images = parse_images(
        "offset_test_images.log"
    )

    require(
        set(test_images) == set(TEST_IMAGES),
        "Unexpected test image list"
    )

    for image in TEST_IMAGES:

        require(
            image not in before,
            f"Test image existed before build: {image}"
        )

        require(
            image in after,
            f"Missing test image: {image}"
        )

        require(
            after[image] == test_images[image],
            f"Test image ID mismatch: {image}"
        )

    return "3/3 test images created with separate tags"


def check_main_containers():

    before = parse_containers(
        "before_offset_test_build_containers.log"
    )

    after = parse_containers(
        "after_offset_test_build_containers.log"
    )

    require(
        set(before) == set(MAIN_CONTAINERS),
        "Missing main containers before build"
    )

    require(
        set(after) == set(MAIN_CONTAINERS),
        "Missing main containers after build"
    )

    for name in MAIN_CONTAINERS:

        require(
            before[name] == after[name],
            f"Main container changed: {name}"
        )

        require(
            after[name]["running"],
            f"Container not running: {name}"
        )

    return "4/4 main containers unchanged and running"


def check_main_storage():

    before = json.loads(
        read_snapshot(
            "before_offset_test_build_archiver_mount.json"
        )
    )

    after = json.loads(
        read_snapshot(
            "after_offset_test_build_archiver_mount.json"
        )
    )

    require(
        before == after,
        "Main Archiver mount changed"
    )

    require(
        len(after) == 1,
        "Unexpected mount count"
    )

    mount = after[0]

    require(
        mount["Type"] == "bind",
        "Main storage is not a bind mount"
    )

    require(
        mount["Destination"] == "/data/seismic",
        "Unexpected storage destination"
    )

    source = mount["Source"].replace("\\", "/")

    require(
        source.endswith(
            "/experiments/scaling_results/docker_storage"
        ),
        "Unexpected main storage source"
    )

    return "Main Archiver storage mount unchanged"


def check_image_validation(
    filename,
    service,
    source_count,
    check_numpy=False
):

    lines = read_lines(
        LOG_DIR / filename
    )

    required_lines = [
        f"{service}: PASS",
        "Kafka: 3.0.13",
        f"Source files: {source_count}",
        "Configuration validation: PASS"
    ]

    if check_numpy:
        required_lines.append("NumPy: 2.5.5")

    for expected in required_lines:

        require(
            expected in lines,
            f"Missing validation result: {expected}"
        )

    require(
        not any(
            "Traceback" in line
            for line in lines
        ),
        "Python traceback found"
    )

    return (
        f"{service} dependencies, source files "
        "and configuration validation passed"
    )


def check_consumer_groups():

    before = read_lines(
        SNAPSHOT_DIR
        / "before_offset_test_build_groups.log"
    )

    after = read_lines(
        SNAPSHOT_DIR
        / "after_offset_test_build_groups.log"
    )

    require(
        len(before) == 11
        and len(set(before)) == 11,
        "Unexpected initial consumer group count"
    )

    require(
        sorted(before) == sorted(after),
        "Consumer group list changed"
    )

    require(
        set(MAIN_GROUPS).issubset(after),
        "Missing main consumer groups"
    )

    return "11/11 consumer groups unchanged"


def check_no_test_groups():

    groups = read_lines(
        SNAPSHOT_DIR
        / "after_offset_test_build_groups.log"
    )

    test_groups = [
        group
        for group in groups
        if group.startswith("offset_test_")
    ]

    require(
        not test_groups,
        f"Unexpected test groups: {test_groups}"
    )

    return "No test consumer groups created"


def check_main_offsets():

    before = parse_main_offsets(
        "initial_offsets.log"
    )

    after = parse_main_offsets(
        "after_offset_test_build_offsets.log"
    )

    expected_keys = {
        (group, topic, partition)
        for group, topic in MAIN_GROUPS.items()
        for partition in range(3)
    }

    require(
        set(before) == expected_keys,
        "Invalid initial main partition list"
    )

    require(
        before == after,
        "Main offsets changed"
    )

    for current, end, lag in after.values():

        require(
            current == end and lag == 0,
            "Non-zero main consumer lag"
        )

    return "9/9 main partition offsets unchanged; lag = 0"


def check_test_offsets():

    before = parse_test_offsets(
        "test_topics_latest_offsets.log"
    )

    after = parse_test_offsets(
        "after_offset_test_build_test_topic_offsets.log"
    )

    expected = {
        (topic, partition): 0
        for topic, count in TEST_TOPICS.items()
        for partition in range(count)
    }

    require(
        before == expected,
        "Unexpected initial test topic offsets"
    )

    require(
        after == expected,
        "Test topic offsets changed"
    )

    return "8/8 test partition offsets remain zero"


def check_no_test_containers():

    lines = read_lines(
        SNAPSHOT_DIR
        / "offset_test_container_status.log"
    )

    require(
        len(lines) == 1
        and lines[0].startswith("NAME")
        and "STATUS" in lines[0],
        "Unexpected test container status"
    )

    return "No persistent test containers created"


def check_test_compose():

    content = read_snapshot(
        "offset_test_compose_config.yaml"
    )

    required_values = [
        "name: eews-offset-test",
        "image: eews-detector:offset-test",
        "image: eews-archiver:offset-test",
        "image: eews-dss:offset-test",
        "CONSUMER_GROUP: offset_test_detector_group",
        "CONSUMER_GROUP: offset_test_archiver_group",
        "CONSUMER_GROUP: offset_test_dss_group",
        "INPUT_TOPIC: offset_test_seismic_raw",
        "INPUT_TOPIC: offset_test_p_wave_results",
        "OUTPUT_TOPIC: offset_test_p_wave_results",
        "OUTPUT_TOPIC: offset_test_archive_events",
        "OUTPUT_TOPIC: offset_test_alerts",
        "PROCESSING_MODE: sequential",
        "name: kafka_default",
        "external: true",
        "create_host_path: false"
    ]

    for value in required_values:

        require(
            value in content,
            f"Missing Compose configuration: {value}"
        )

    require(
        content.count(
            "AUTO_OFFSET_RESET: earliest"
        ) == 3,
        "Unexpected offset reset configuration"
    )

    require(
        content.count(
            "BOOTSTRAP_SERVERS: broker:19092"
        ) == 3,
        "Unexpected Kafka bootstrap configuration"
    )

    for image in MAIN_IMAGES:

        require(
            image not in content,
            f"Main image used by test Compose: {image}"
        )

    normalized = content.replace("\\", "/")

    require(
        "/experiments/offset_results/storage"
        in normalized,
        "Missing test storage path"
    )

    require(
        "/experiments/scaling_results/docker_storage"
        not in normalized,
        "Test Compose uses main storage"
    )

    return "Test Compose isolation markers verified"


# =====================================================
# REPORT GENERATION
# =====================================================

def main():

    checks = [
        (
            "Main Compose configuration",
            check_main_compose
        ),
        (
            "Main Docker images",
            check_main_images
        ),
        (
            "Test Docker images",
            check_test_images
        ),
        (
            "Main containers",
            check_main_containers
        ),
        (
            "Main storage mount",
            check_main_storage
        ),
        (
            "Detector image validation",
            lambda: check_image_validation(
                "offset_test_detector_image_validation.log",
                "Detector",
                4,
                True
            )
        ),
        (
            "Archiver image validation",
            lambda: check_image_validation(
                "offset_test_archiver_image_validation.log",
                "Archiver",
                3
            )
        ),
        (
            "DSS image validation",
            lambda: check_image_validation(
                "offset_test_dss_image_validation.log",
                "DSS",
                2
            )
        ),
        (
            "Consumer group comparison",
            check_consumer_groups
        ),
        (
            "No test consumer groups",
            check_no_test_groups
        ),
        (
            "Main partition offsets",
            check_main_offsets
        ),
        (
            "Test partition offsets",
            check_test_offsets
        ),
        (
            "No persistent test containers",
            check_no_test_containers
        ),
        (
            "Test Compose configuration",
            check_test_compose
        )
    ]

    results = []

    for check_id, (name, function) in enumerate(
        checks, start=1
    ):

        try:

            detail = function()
            status = "PASS"

        except Exception as error:

            detail = str(error)
            status = "FAIL"

        results.append({
            "check_id": check_id,
            "check_name": name,
            "status": status,
            "details": detail
        })

    passed = sum(
        row["status"] == "PASS"
        for row in results
    )

    failed = len(results) - passed

    RESULT_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    with CSV_PATH.open(
        "w",
        encoding="utf-8-sig",
        newline=""
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=[
                "check_id",
                "check_name",
                "status",
                "details"
            ]
        )

        writer.writeheader()
        writer.writerows(results)

    report = [
        "=" * 65,
        "EEWS - OFFSET TEST BUILD SUMMARY",
        "=" * 65,
        "",
        "Task: 2.3.9 - Separate Docker Compose environment",
        ""
    ]

    for row in results:

        report.append(
            f"[{row['status']}] "
            f"{row['check_id']:02d}. "
            f"{row['check_name']}"
        )

        report.append(
            f"    {row['details']}"
        )

    report.extend([
        "",
        "=" * 65,
        "FINAL RESULT",
        "=" * 65,
        f"Total checks: {len(results)}",
        f"Passed: {passed}",
        f"Failed: {failed}",
        (
            "Overall status: PASS"
            if failed == 0
            else "Overall status: FAIL"
        ),
        "",
        "LIMITATIONS:",
        "- Validation uses stored evidence only.",
        "- No live Kafka connection is performed.",
        "- Compose checks use text markers, not a YAML parser.",
        "- Image validation checks stored offline test logs.",
        "- Live test consumer groups are not verified.",
        "- Test storage runtime isolation is not verified.",
        "- Fault recovery and exactly-once are not established.",
        "- Shared Kafka broker is not resource-isolated.",
        "",
        f"CSV: {CSV_PATH.name}",
        f"LOG: {LOG_PATH.name}"
    ])

    report_text = "\n".join(report) + "\n"

    LOG_PATH.write_text(
        report_text,
        encoding="utf-8"
    )

    print(report_text)

    return 0 if failed == 0 else 1


if __name__ == "__main__":

    sys.exit(main())
