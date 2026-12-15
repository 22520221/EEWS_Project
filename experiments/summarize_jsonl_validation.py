import csv
import hashlib
import re
import sys
from collections import Counter
from pathlib import Path

if __package__:
    from .validate_offset_storage import (
        discover_jsonl_files,
        count_storage_lines,
    )
else:
    from validate_offset_storage import (
        discover_jsonl_files,
        count_storage_lines,
    )

BASE_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = BASE_DIR.parent
RESULTS_DIR = BASE_DIR / "offset_results"

LOG_FILE = (
    RESULTS_DIR / "logs"
    / "jsonl_validation_unit_tests.log"
)

SNAPSHOT_DIR = RESULTS_DIR / "snapshots"

BASELINE_FILE = (
    SNAPSHOT_DIR
    / "after_run_initialization_main_sha256.log"
)

SPEC_FILE = (
    RESULTS_DIR / "runs"
    / "JSONL_VALIDATION.md"
)

MAIN_STORAGE = (
    BASE_DIR / "scaling_results"
    / "docker_storage"
)

TEST_STORAGE = RESULTS_DIR / "storage"

OUTPUT_FILE = (
    RESULTS_DIR
    / "jsonl_validation_summary.csv"
)

EXPECTED_TEST_GROUPS = {
    "TestFixtures": 6,
    "TestFileDiscovery": 8,
    "TestJSONLReader": 12,
    "TestJSONParser": 12,
    "TestArchiveSchema": 12,
    "TestRecordIdentity": 16,
    "TestNumericValidation": 12,
    "TestWaveformValidation": 14,
    "TestRecordDiagnostics": 12,
    "TestStorageValidation": 16,
}

EXPECTED_TEST_COUNT = sum(
    EXPECTED_TEST_GROUPS.values()
)

EXPECTED_SECTIONS = {
    "Purpose",
    "Existing Storage Format",
    "Supported Record Types",
    "Base Fields",
    "Waveform Fields",
    "File Validation",
    "JSON Validation",
    "Schema Validation",
    "Identity Validation",
    "Numeric Validation",
    "Waveform Validation",
    "Validation Profiles",
    "Record Scope",
    "Record Classification",
    "Error Information",
    "Reading Strategy",
    "Payload Integrity",
    "Limitations",
}

RULE_GROUPS = {
    "F": 4,
    "J": 6,
    "S": 8,
    "I": 8,
    "N": 5,
    "W": 7,
}

EXPECTED_RULE_IDS = {
    f"{prefix}{number:02d}"
    for prefix, count in RULE_GROUPS.items()
    for number in range(1, count + 1)
}

EXPECTED_SNAPSHOT_STAGES = {
    "discovery",
    "reading",
    "parsing",
    "identity",
    "signal",
    "diagnostics",
    "unit_tests",
}

EXPECTED_SNAPSHOT_NAMES = {
    f"after_jsonl_{stage}_main_sha256.log"
    for stage in EXPECTED_SNAPSHOT_STAGES
}

EXPECTED_MAIN_FILES = 8
EXPECTED_JSONL_FILES = 5
EXPECTED_JSONL_LINES = 277
EXPECTED_JSONL_BYTES = 2996883


def read_text(path):
    return path.read_text(encoding="utf-8")


def parse_test_log():
    text = read_text(LOG_FILE)

    pattern = (
        r"^(test_\w+) "
        r"\(test_offset_storage_validation\."
        r"(\w+)\.(test_\w+)\)"
        r" \.\.\. ok$"
    )

    matches = re.findall(
        pattern,
        text,
        re.MULTILINE
    )

    return text, matches


def parse_snapshot(path):
    entries = {}

    for line in read_text(path).splitlines():
        match = re.fullmatch(
            r"([0-9a-f]{64})  (.+)",
            line
        )

        if match is None:
            raise ValueError(
                f"Invalid snapshot line: {line}"
            )

        digest, filename = match.groups()

        if filename in entries:
            raise ValueError(
                f"Duplicate snapshot path: {filename}"
            )

        entries[filename] = digest

    return entries


def calculate_sha256(path):
    digest = hashlib.sha256()

    with path.open("rb") as file:
        for chunk in iter(
            lambda: file.read(1024 * 1024),
            b""
        ):
            digest.update(chunk)

    return digest.hexdigest()


def create_storage_snapshot(storage_dir):
    if not storage_dir.is_dir():
        raise NotADirectoryError(
            str(storage_dir)
        )

    return {
        path.relative_to(storage_dir).as_posix():
            calculate_sha256(path)
        for path in sorted(storage_dir.rglob("*"))
        if path.is_file()
    }


def check_unit_test_log():
    text = read_text(LOG_FILE)

    passed = (
        bool(text.strip())
        and text.strip().endswith("OK")
    )

    return passed, (
        f"Log size: {LOG_FILE.stat().st_size} bytes"
    )


def check_unit_test_count():
    text, matches = parse_test_log()

    identities = {
        (group, method)
        for _, group, method in matches
    }

    reported = re.findall(
        r"^Ran (\d+) tests\b",
        text,
        re.MULTILINE
    )

    passed = (
        len(matches) == EXPECTED_TEST_COUNT
        and len(identities) == EXPECTED_TEST_COUNT
        and reported == [str(EXPECTED_TEST_COUNT)]
        and all(
            name == method
            for name, _, method in matches
        )
    )

    return passed, (
        f"Passed tests: {len(matches)}; "
        f"Unique tests: {len(identities)}; "
        f"Expected: {EXPECTED_TEST_COUNT}"
    )


def check_unit_test_groups():
    _, matches = parse_test_log()

    counts = Counter(
        group for _, group, _ in matches
    )

    passed = (
        dict(counts) == EXPECTED_TEST_GROUPS
    )

    details = "; ".join(
        f"{name}={count}"
        for name, count in sorted(counts.items())
    )

    return passed, details


def check_specification():
    text = read_text(SPEC_FILE)

    sections = re.findall(
        r"^## (.+)$",
        text,
        re.MULTILINE
    )

    passed = (
        len(sections) == len(EXPECTED_SECTIONS)
        and set(sections) == EXPECTED_SECTIONS
    )

    return passed, (
        f"Main sections: {len(sections)}; "
        f"Expected: {len(EXPECTED_SECTIONS)}"
    )


def check_validation_rules():
    text = read_text(SPEC_FILE)

    actual = set(
        re.findall(
            r"\b[FJSINW]\d{2}\b",
            text
        )
    )

    missing = sorted(
        EXPECTED_RULE_IDS - actual
    )

    unexpected = sorted(
        actual - EXPECTED_RULE_IDS
    )

    passed = (
        actual == EXPECTED_RULE_IDS
    )

    return passed, (
        f"Rules: {len(actual)}; "
        f"Expected: {len(EXPECTED_RULE_IDS)}; "
        f"Missing: {missing}; "
        f"Unexpected: {unexpected}"
    )


def check_snapshot_inventory():
    files = list(
        SNAPSHOT_DIR.glob(
            "after_jsonl_*_main_sha256.log"
        )
    )

    names = {path.name for path in files}

    passed = (
        names == EXPECTED_SNAPSHOT_NAMES
    )

    return passed, (
        f"Snapshots: {len(files)}; "
        f"Expected: {len(EXPECTED_SNAPSHOT_NAMES)}"
    )


def check_snapshot_consistency():
    baseline = BASELINE_FILE.read_bytes()

    if not baseline:
        return False, "Baseline snapshot is empty"

    matched = 0

    for name in sorted(EXPECTED_SNAPSHOT_NAMES):
        path = SNAPSHOT_DIR / name

        if path.read_bytes() == baseline:
            matched += 1

    passed = (
        matched == len(EXPECTED_SNAPSHOT_NAMES)
    )

    return passed, (
        f"Matching snapshots: {matched}/"
        f"{len(EXPECTED_SNAPSHOT_NAMES)}"
    )


def check_protected_file_inventory():
    entries = parse_snapshot(BASELINE_FILE)

    jsonl_count = sum(
        Path(name).suffix.lower() == ".jsonl"
        for name in entries
    )

    txt_count = sum(
        Path(name).suffix.lower() == ".txt"
        for name in entries
    )

    passed = (
        len(entries) == EXPECTED_MAIN_FILES
        and jsonl_count == EXPECTED_JSONL_FILES
        and txt_count == 3
    )

    return passed, (
        f"Protected files: {len(entries)}; "
        f"JSONL: {jsonl_count}; "
        f"TXT: {txt_count}"
    )


def check_current_main_storage():
    expected = parse_snapshot(BASELINE_FILE)
    actual = create_storage_snapshot(MAIN_STORAGE)

    missing = sorted(
        set(expected) - set(actual)
    )

    unexpected = sorted(
        set(actual) - set(expected)
    )

    changed = sorted(
        name
        for name in set(expected) & set(actual)
        if expected[name] != actual[name]
    )

    passed = (
        bool(expected)
        and actual == expected
    )

    return passed, (
        f"Files: {len(actual)}; "
        f"Missing: {missing}; "
        f"Unexpected: {unexpected}; "
        f"Changed: {changed}"
    )


def check_historical_inventory():
    files = discover_jsonl_files(
        MAIN_STORAGE
    )

    counts = count_storage_lines(
        MAIN_STORAGE
    )

    passed = (
        len(files) == EXPECTED_JSONL_FILES
        and counts["total_lines"]
            == EXPECTED_JSONL_LINES
        and counts["total_bytes"]
            == EXPECTED_JSONL_BYTES
    )

    return passed, (
        f"JSONL files: {len(files)}; "
        f"Lines: {counts['total_lines']}; "
        f"Bytes: {counts['total_bytes']}"
    )


def check_test_storage():
    if not TEST_STORAGE.is_dir():
        return False, "Test storage does not exist"

    files = [
        path for path in TEST_STORAGE.rglob("*")
        if path.is_file()
    ]

    return not files, (
        f"Test storage files: {len(files)}"
    )


def check_implementation_files():
    paths = [
        BASE_DIR / "validate_offset_storage.py",
        PROJECT_ROOT / "tests"
        / "test_offset_storage_validation.py",
    ]

    missing = [
        str(path.relative_to(PROJECT_ROOT))
        for path in paths
        if not path.is_file()
        or path.stat().st_size == 0
    ]

    return not missing, (
        f"Required files: {len(paths)}; "
        f"Missing or empty: {missing}"
    )


CHECKS = [
    (
        "C01",
        "Unit Test Log",
        check_unit_test_log
    ),
    (
        "C02",
        "Unit Test Count",
        check_unit_test_count
    ),
    (
        "C03",
        "Unit Test Groups",
        check_unit_test_groups
    ),
    (
        "C04",
        "Validation Specification",
        check_specification
    ),
    (
        "C05",
        "Validation Rules",
        check_validation_rules
    ),
    (
        "C06",
        "Snapshot Inventory",
        check_snapshot_inventory
    ),
    (
        "C07",
        "Snapshot Consistency",
        check_snapshot_consistency
    ),
    (
        "C08",
        "Protected File Inventory",
        check_protected_file_inventory
    ),
    (
        "C09",
        "Current Main Storage",
        check_current_main_storage
    ),
    (
        "C10",
        "Historical JSONL Inventory",
        check_historical_inventory
    ),
    (
        "C11",
        "Test Storage Preservation",
        check_test_storage
    ),
    (
        "C12",
        "Required Implementation Files",
        check_implementation_files
    ),
]


def run_checks():
    results = []

    for check_id, name, function in CHECKS:
        try:
            passed, details = function()

        except (OSError, ValueError) as error:
            passed = False
            details = (
                f"{type(error).__name__}: {error}"
            )

        results.append({
            "check_id": check_id,
            "check_name": name,
            "status": "PASS" if passed else "FAIL",
            "details": details,
        })

    return results


def write_summary(results):
    OUTPUT_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    fields = [
        "check_id",
        "check_name",
        "status",
        "details",
    ]

    with OUTPUT_FILE.open(
        "w",
        encoding="utf-8",
        newline=""
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=fields
        )

        writer.writeheader()
        writer.writerows(results)


def main():
    results = run_checks()

    write_summary(results)

    print("=" * 65)
    print("EEWS - JSONL VALIDATION SUMMARY")
    print("=" * 65)

    for row in results:
        print(
            f"{row['check_id']} "
            f"{row['check_name']}: "
            f"{row['status']}"
        )

        print(f"  {row['details']}")

    passed = sum(
        row["status"] == "PASS"
        for row in results
    )

    failed = len(results) - passed

    print("-" * 65)
    print(f"Total checks: {len(results)}")
    print(f"Passed: {passed}")
    print(f"Failed: {failed}")
    print(f"Summary file: {OUTPUT_FILE}")

    if failed:
        print("Overall result: FAIL")
        return 1

    print("Overall result: PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())