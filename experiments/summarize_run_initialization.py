import csv
import json
import re
import subprocess
import sys

from pathlib import Path


BASE_DIR = Path(__file__).resolve().parent
PROJECT_DIR = BASE_DIR.parent

RESULT_DIR = BASE_DIR / "offset_results"
RUNS_DIR = RESULT_DIR / "runs"
SNAPSHOTS_DIR = RESULT_DIR / "snapshots"
TEMPLATES_DIR = RUNS_DIR / "templates"

UNIT_TEST_LOG = (
    RESULT_DIR
    / "logs"
    / "run_initialization_unit_tests.log"
)

OUTPUT_FILE = (
    RESULT_DIR
    / "run_initialization_summary.csv"
)

TEST_IDS = (
    "INIT-CHECK-001",
    "INIT-CHECK-002",
)

EXPECTED_DIRS = {
    "expected",
    "actual",
    "snapshots",
    "logs",
    "reports",
}

EXPECTED_FILES = {
    "manifest.json",
    "expected/events.csv",
    "reports/summary.csv",
    "reports/validation.json",
}

EXPECTED_SOURCES = {
    "seismic_raw",
    "p_wave_results",
    "storage_events",
    "archive_events",
    "alerts",
}


def read_json(path):
    return json.loads(
        path.read_text(encoding="utf-8-sig")
    )


def read_csv(path):
    with path.open(
        encoding="utf-8-sig",
        newline="",
    ) as file:
        return list(csv.reader(file))


def require(condition, message):
    if not condition:
        raise ValueError(message)


def check_unit_tests():
    text = UNIT_TEST_LOG.read_text(
        encoding="utf-8"
    )

    passed = re.findall(
        r"\.\.\. ok\s*$",
        text,
        re.MULTILINE,
    )

    require(
        len(passed) == 16,
        "Expected 16 passed unit tests",
    )

    require(
        "Ran 16 tests" in text,
        "Invalid unit test count",
    )

    require(
        text.strip().endswith("OK"),
        "Unit test execution did not pass",
    )

    return "16/16 unit tests passed"


def check_run_structure():
    for test_id in TEST_IDS:
        run_dir = RUNS_DIR / test_id

        directories = {
            path.name
            for path in run_dir.iterdir()
            if path.is_dir()
        }

        files = {
            path.relative_to(run_dir).as_posix()
            for path in run_dir.rglob("*")
            if path.is_file()
        }

        require(
            directories == EXPECTED_DIRS,
            f"Invalid directories: {test_id}",
        )

        require(
            files == EXPECTED_FILES,
            f"Invalid files: {test_id}",
        )

    return "2 runs, 5 directories and 4 files each"


def check_identities():
    run_ids = set()

    for test_id in TEST_IDS:
        manifest = read_json(
            RUNS_DIR / test_id / "manifest.json"
        )

        identity = manifest["identity"]

        require(
            identity["scenario_id"] == "INIT-CHECK",
            f"Invalid scenario: {test_id}",
        )

        require(
            identity["test_id"] == test_id,
            f"Invalid Test ID: {test_id}",
        )

        run_id = identity["run_id"]

        require(
            re.fullmatch(r"[0-9A-F]{8}", run_id),
            f"Invalid Run ID: {test_id}",
        )

        require(
            run_id not in run_ids,
            f"Duplicate Run ID: {run_id}",
        )

        run_ids.add(run_id)

    return "2 unique Test IDs and Run IDs"


def check_manifests():
    template = read_json(
        TEMPLATES_DIR / "manifest.template.json"
    )

    sections = (
        "workload",
        "kafka",
        "processing",
        "failure_injection",
        "storage",
        "expected_results",
        "evidence",
        "validation",
    )

    for test_id in TEST_IDS:
        manifest = read_json(
            RUNS_DIR / test_id / "manifest.json"
        )

        require(
            manifest["schema_version"] == "1.0",
            "Invalid manifest version",
        )

        require(
            manifest["execution"]["status"]
            == "CREATED",
            "Invalid execution status",
        )

        require(
            manifest["execution"]["created_at"],
            "Missing creation timestamp",
        )

        for key in (
            "started_at",
            "finished_at",
            "git_commit",
            "error",
        ):
            require(
                manifest["execution"][key] is None,
                f"Unexpected execution value: {key}",
            )

        for section in sections:
            require(
                manifest[section] == template[section],
                f"Manifest mismatch: {section}",
            )

    return "2 manifests match initialization configuration"


def check_validation_reports():
    template = read_json(
        TEMPLATES_DIR / "validation.template.json"
    )

    for test_id in TEST_IDS:
        run_dir = RUNS_DIR / test_id

        manifest = read_json(
            run_dir / "manifest.json"
        )

        report = read_json(
            run_dir / "reports" / "validation.json"
        )

        require(
            report["identity"] == manifest["identity"],
            f"Identity mismatch: {test_id}",
        )

        require(
            report["validation"]
            == template["validation"],
            "Invalid validation status",
        )

        require(
            "source_result_template" not in report,
            "Template section was not removed",
        )

        require(
            set(report["sources"]) == EXPECTED_SOURCES,
            "Invalid validation sources",
        )

        for source in report["sources"].values():
            require(
                source
                == template["source_result_template"],
                "Invalid initial source result",
            )

        criteria = {
            key: manifest["validation"][key]
            for key in template["criteria"]
        }

        require(
            report["criteria"] == criteria,
            "Validation criteria mismatch",
        )

        require(
            report["evidence"] == template["evidence"],
            "Validation evidence mismatch",
        )

        require(
            report["diagnostics"]
            == template["diagnostics"],
            "Invalid initial diagnostics",
        )

    return "2 reports, 5 sources each, NOT_RUN"


def check_csv_templates():
    expected_template = read_csv(
        TEMPLATES_DIR
        / "expected_events.template.csv"
    )

    summary_template = read_csv(
        TEMPLATES_DIR
        / "validation_summary.template.csv"
    )

    require(
        len(expected_template) == 1
        and len(expected_template[0]) == 16,
        "Invalid expected events template",
    )

    require(
        len(summary_template) == 1
        and len(summary_template[0]) == 19,
        "Invalid summary template",
    )

    for test_id in TEST_IDS:
        run_dir = RUNS_DIR / test_id

        expected = read_csv(
            run_dir / "expected" / "events.csv"
        )

        summary = read_csv(
            run_dir / "reports" / "summary.csv"
        )

        require(
            expected == expected_template,
            f"Expected CSV mismatch: {test_id}",
        )

        require(
            summary == summary_template,
            f"Summary CSV mismatch: {test_id}",
        )

    return "16 and 19 columns, no data rows"


def compare_snapshots(name, expected_count):
    before = SNAPSHOTS_DIR / f"before_{name}"
    after = SNAPSHOTS_DIR / f"after_{name}"

    before_bytes = before.read_bytes()
    after_bytes = after.read_bytes()

    require(
        bool(before_bytes) and bool(after_bytes),
        "Empty snapshot evidence",
    )

    require(
        before_bytes == after_bytes,
        "Snapshot mismatch",
    )

    lines = before_bytes.decode(
        "utf-8-sig"
    ).splitlines()

    if name == "run_initialization_test_sha256.log":
        require(
            lines[0] == f"File count: {expected_count}",
            "Invalid test storage file count",
        )

        lines = lines[1:]

    hash_lines = [
        line for line in lines
        if line.strip()
    ]

    require(
        len(hash_lines) == expected_count,
        "Unexpected number of file hashes",
    )

    filenames = set()

    for line in hash_lines:
        match = re.fullmatch(
            r"([0-9a-f]{64})  (.+)",
            line,
        )

        require(
            match is not None,
            "Invalid SHA-256 evidence format",
        )

        filenames.add(match.group(2))

    require(
        len(filenames) == expected_count,
        "Duplicate snapshot filenames",
    )

    return f"{expected_count} files, snapshots identical"


def check_git_ignore():
    prefix = (
        "experiments/offset_results/runs/"
        "INIT-CHECK-001/"
    )

    ignored = (
        "actual/storage_events.jsonl",
        "actual/kafka_events.csv",
        "expected/events.jsonl",
    )

    tracked_candidates = (
        "manifest.json",
        "expected/events.csv",
        "reports/summary.csv",
        "reports/validation.json",
    )

    for path in ignored:
        result = subprocess.run(
            ["git", "check-ignore", "-q", prefix + path],
            cwd=PROJECT_DIR,
            capture_output=True,
        )

        require(
            result.returncode == 0,
            f"Expected ignored path: {path}",
        )

    for path in tracked_candidates:
        result = subprocess.run(
            ["git", "check-ignore", "-q", prefix + path],
            cwd=PROJECT_DIR,
            capture_output=True,
        )

        require(
            result.returncode == 1,
            f"Unexpected ignored path: {path}",
        )

    return "3 ignored and 4 non-ignored paths"


def main():
    checks = (
        ("C01", "Unit tests", check_unit_tests),
        ("C02", "Run structure", check_run_structure),
        ("C03", "Unique identities", check_identities),
        ("C04", "Manifest consistency", check_manifests),
        ("C05", "Validation reports", check_validation_reports),
        ("C06", "CSV templates", check_csv_templates),
        (
            "C07",
            "Previous run preservation",
            lambda: compare_snapshots(
                "second_run_sha256.log", 4
            ),
        ),
        (
            "C08",
            "Main storage preservation",
            lambda: compare_snapshots(
                "run_initialization_main_sha256.log", 8
            ),
        ),
        (
            "C09",
            "Test storage preservation",
            lambda: compare_snapshots(
                "run_initialization_test_sha256.log", 0
            ),
        ),
        ("C10", "Git ignore rules", check_git_ignore),
    )

    rows = []

    print("=" * 60)
    print("EEWS - RUN INITIALIZATION SUMMARY")
    print("=" * 60)

    for check_id, name, function in checks:
        try:
            details = function()
            status = "PASS"

        except Exception as error:
            details = str(error)
            status = "FAIL"

        rows.append({
            "check_id": check_id,
            "check_name": name,
            "status": status,
            "details": details,
        })

        print(f"{check_id} | {name} | {status}")
        print(f"    {details}")

    with OUTPUT_FILE.open(
        "w",
        encoding="utf-8",
        newline="",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=[
                "check_id",
                "check_name",
                "status",
                "details",
            ],
        )

        writer.writeheader()
        writer.writerows(rows)

    passed = sum(
        row["status"] == "PASS"
        for row in rows
    )

    print("-" * 60)
    print(f"Passed checks: {passed}/{len(rows)}")
    print("Summary file:", OUTPUT_FILE)

    if passed == len(rows):
        print("Overall status: PASS")
        return 0

    print("Overall status: FAIL")
    return 1


if __name__ == "__main__":
    sys.exit(main())