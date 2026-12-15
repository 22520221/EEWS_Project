import csv
import io
import json
import subprocess
import sys

from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch


PROJECT_ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(PROJECT_ROOT))


from experiments import offset_storage_statistics as stats

from check_validation_statistics_integration import (
    make_record,
    write_records,
    TARGET_RUN_ID,
    OTHER_RUN_ID
)


REPORT_NAMES = {
    "message_statistics.json",
    "message_statistics.csv",
    "event_id_statistics.csv",
    "run_id_statistics.csv",
    "file_statistics.csv",
    "error_rule_statistics.csv"
}


def snapshot(directory):

    return {
        path.relative_to(directory).as_posix():
        path.read_bytes()
        for path in directory.rglob("*")
        if path.is_file()
    }


def read_csv(path):

    with path.open(
        "r",
        encoding="utf-8",
        newline=""
    ) as file:

        return list(csv.DictReader(file))


def run_cli(storage_dir, output_dir):

    return subprocess.run(
        [
            sys.executable,
            "-m",
            "experiments.offset_storage_statistics",
            "--storage-dir",
            str(storage_dir),
            "--run-id",
            TARGET_RUN_ID,
            "--output-dir",
            str(output_dir)
        ],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=60
    )


# ==========================================
# REPORT CONSISTENCY
# ==========================================

def check_report_consistency(report_dir):

    report_dir = Path(report_dir)

    assert {
        path.name
        for path in report_dir.iterdir()
    } == REPORT_NAMES

    data = json.loads(
        (
            report_dir
            / "message_statistics.json"
        ).read_text(encoding="utf-8")
    )

    assert len(data) == 29

    # Summary CSV: 20 scalar fields

    summary_rows = read_csv(
        report_dir
        / "message_statistics.csv"
    )

    expected_summary = {
        key: (
            str(value).lower()
            if isinstance(value, bool)
            else str(value)
        )
        for key, value in data.items()
        if not isinstance(value, dict)
    }

    assert len(summary_rows) == 20

    assert {
        row["metric"]: row["value"]
        for row in summary_rows
    } == expected_summary

    # Event ID CSV: three mappings

    event_rows = read_csv(
        report_dir
        / "event_id_statistics.csv"
    )

    expected_events = [
        {
            "event_id": event_id,
            "total_count": str(
                data["event_id_counts"][event_id]
            ),
            "valid_count": str(
                data["valid_event_id_counts"].get(
                    event_id, 0
                )
            ),
            "invalid_count": str(
                data["invalid_event_id_counts"].get(
                    event_id, 0
                )
            )
        }
        for event_id in sorted(
            data["event_id_counts"]
        )
    ]

    assert event_rows == expected_events

    # Run ID CSV: two mappings

    run_rows = read_csv(
        report_dir
        / "run_id_statistics.csv"
    )

    expected_runs = [
        {
            "run_id": run_id,
            "total_count": str(
                data["run_id_counts"][run_id]
            ),
            "excluded_count": str(
                data["excluded_run_id_counts"].get(
                    run_id, 0
                )
            ),
            "is_target": str(
                run_id == data["target_run_id"]
            ).lower()
        }
        for run_id in sorted(
            data["run_id_counts"]
        )
    ]

    assert run_rows == expected_runs

    # File CSV: two mappings

    file_rows = read_csv(
        report_dir
        / "file_statistics.csv"
    )

    filenames = sorted(
        set(data["file_record_counts"])
        | set(data["file_error_counts"])
    )

    expected_files = [
        {
            "source_file": filename,
            "record_count": str(
                data["file_record_counts"].get(
                    filename, 0
                )
            ),
            "file_error_count": str(
                data["file_error_counts"].get(
                    filename, 0
                )
            )
        }
        for filename in filenames
    ]

    assert file_rows == expected_files

    # Error CSV: two mappings

    error_rows = read_csv(
        report_dir
        / "error_rule_statistics.csv"
    )

    expected_errors = []

    for scope, key in (
        ("RECORD", "error_rule_counts"),
        ("FILE", "file_error_rule_counts")
    ):

        for rule_id, count in sorted(
            data[key].items()
        ):

            expected_errors.append(
                {
                    "error_scope": scope,
                    "rule_id": rule_id,
                    "occurrence_count": str(count)
                }
            )

    assert error_rows == expected_errors

    return data


# ==========================================
# EXISTING CLI REPORTS
# ==========================================

def check_existing_reports(base_dir):

    base_dir = Path(base_dir)

    before = snapshot(base_dir)

    empty = check_report_consistency(
        base_dir / "empty_report"
    )

    assert empty["total_records"] == 0
    assert empty["file_error_count"] == 0
    assert empty["scan_complete"] is True

    print("C01 Empty report consistency: PASS")

    incomplete = check_report_consistency(
        base_dir / "incomplete_report"
    )

    assert incomplete["total_records"] == 0
    assert incomplete["file_error_count"] == 1

    assert incomplete["file_error_rule_counts"] == {
        "F01": 1
    }

    assert incomplete["scan_complete"] is False

    print("C02 Incomplete report consistency: PASS")

    historical = check_report_consistency(
        base_dir / "historical_report"
    )

    assert historical["total_records"] == 277
    assert historical["excluded_records"] == 277
    assert historical["unique_run_ids"] == 11
    assert historical["files_with_records"] == 5
    assert historical["scan_complete"] is True

    print("C03 Historical report consistency: PASS")

    assert snapshot(base_dir) == before

    print("C04 Existing report preservation: PASS")


# ==========================================
# MIXED DATA CLI
# ==========================================

def check_mixed_cli():

    with TemporaryDirectory() as temp_dir:

        root = Path(temp_dir)

        storage_dir = root / "storage"
        storage_dir.mkdir()

        warning_record = make_record(
            TARGET_RUN_ID, 2
        )

        warning_record["extra_test_field"] = True

        missing_event = make_record(
            TARGET_RUN_ID, 4
        )

        del missing_event["event_id"]

        write_records(
            storage_dir / "worker01.jsonl",
            [
                make_record(TARGET_RUN_ID, 1),
                warning_record,
                make_record(OTHER_RUN_ID, 1)
            ]
        )

        worker02 = storage_dir / "worker02.jsonl"

        write_records(
            worker02,
            [
                make_record(TARGET_RUN_ID, 1),
                make_record(
                    TARGET_RUN_ID,
                    3,
                    amplitude=-1
                ),
                missing_event
            ]
        )

        with worker02.open(
            "a",
            encoding="utf-8"
        ) as file:

            file.write("{invalid json}\n")

        before = snapshot(storage_dir)

        report_dir = root / "mixed_report"

        result = run_cli(
            storage_dir,
            report_dir
        )

        assert result.returncode == 0, (
            result.stderr
        )

        assert "Scan status: COMPLETE" in (
            result.stdout
        )

        assert "Export status: SUCCESS" in (
            result.stdout
        )

        print("C05 Mixed CLI exit code: PASS")

        data = check_report_consistency(
            report_dir
        )

        print("C06 Mixed JSON/CSV consistency: PASS")

        assert data["total_records"] == 7
        assert data["in_scope_records"] == 5
        assert data["valid_records"] == 3
        assert data["invalid_records"] == 3
        assert data["excluded_records"] == 1
        assert data["unresolved_records"] == 1
        assert data["unique_event_ids"] == 3
        assert data["warning_count"] == 1
        assert data["scan_complete"] is True

        print("C07 Mixed record totals: PASS")

        assert data["event_id_counts"] == {
            f"{TARGET_RUN_ID}-000001": 2,
            f"{TARGET_RUN_ID}-000002": 1,
            f"{TARGET_RUN_ID}-000003": 1
        }

        assert data["error_rule_counts"] == {
            "I01": 1,
            "I08": 2,
            "J03": 1,
            "N01": 1,
            "S03": 1
        }

        print("C08 Event and error details: PASS")

        # Repeated export to a new directory

        second_report = root / "second_report"

        second_result = run_cli(
            storage_dir,
            second_report
        )

        assert second_result.returncode == 0

        assert snapshot(report_dir) == snapshot(
            second_report
        )

        print("C09 Deterministic reports: PASS")

        # Reject overwriting an existing report

        report_before = snapshot(report_dir)

        repeated_result = run_cli(
            storage_dir,
            report_dir
        )

        assert repeated_result.returncode == 1

        assert snapshot(report_dir) == report_before

        print("C10 Existing output protection: PASS")

        assert snapshot(storage_dir) == before

        print("C11 Mixed source preservation: PASS")

    assert not root.exists()

    print("C12 Mixed fixture cleanup: PASS")


# ==========================================
# EXPORT FAILURE AND ROLLBACK
# ==========================================

def check_export_failure():

    with TemporaryDirectory() as temp_dir:

        root = Path(temp_dir)

        storage_dir = root / "storage"
        storage_dir.mkdir()

        write_records(
            storage_dir / "worker01.jsonl",
            [
                make_record(TARGET_RUN_ID, 1)
            ]
        )

        source_before = snapshot(storage_dir)

        statistics = stats.collect_storage_statistics(
            storage_dir,
            TARGET_RUN_ID
        )

        existing_report = root / "existing_report"

        stats.export_all_statistics(
            statistics,
            storage_dir,
            existing_report
        )

        report_before = snapshot(existing_report)

        failed_output = root / "failed_report"

        injected_errors = []

        def failing_export(statistics, output_dir):

            output_dir = Path(output_dir)

            # Confirm that three reports were written.

            assert {
                path.name
                for path in output_dir.iterdir()
            } == {
                "message_statistics.json",
                "message_statistics.csv",
                "event_id_statistics.csv"
            }

            # Simulate a partially written fourth report.

            partial_file = (
                output_dir
                / "run_id_statistics.csv"
            )

            partial_file.write_text(
                "partial report\n",
                encoding="utf-8"
            )

            injected_errors.append(True)

            raise OSError(
                "Simulated report export failure"
            )

        with patch.object(
            stats,
            "export_run_statistics_csv",
            side_effect=failing_export
        ):

            try:

                stats.export_all_statistics(
                    statistics,
                    storage_dir,
                    failed_output
                )

            except OSError as error:

                assert str(error) == (
                    "Simulated report export failure"
                )

            else:

                raise AssertionError(
                    "Expected export failure"
                )

        assert injected_errors == [True]

        print("C13 Export failure injection: PASS")

        assert not failed_output.exists()

        print("C14 Partial report rollback: PASS")

        assert snapshot(existing_report) == (
            report_before
        )

        print("C15 Previous report preservation: PASS")

        assert snapshot(storage_dir) == source_before

        print("C16 Source preservation on failure: PASS")

        # Verify CLI error handling in the same process.

        stdout = io.StringIO()
        stderr = io.StringIO()

        with patch.object(
            stats,
            "export_run_statistics_csv",
            side_effect=failing_export
        ):

            with redirect_stdout(stdout):

                with redirect_stderr(stderr):

                    exit_code = stats.main(
                        [
                            "--storage-dir",
                            str(storage_dir),
                            "--run-id",
                            TARGET_RUN_ID,
                            "--output-dir",
                            str(failed_output)
                        ]
                    )

        assert exit_code == 1

        assert "Simulated report export failure" in (
            stderr.getvalue()
        )

        assert "Export status: SUCCESS" not in (
            stdout.getvalue()
        )

        assert not failed_output.exists()

        print("C17 CLI export error handling: PASS")

        # Retry without the injected error.

        recovered = stats.export_all_statistics(
            statistics,
            storage_dir,
            failed_output
        )

        assert len(recovered) == 6

        data = check_report_consistency(
            failed_output
        )

        assert data["valid_records"] == 1

        assert snapshot(storage_dir) == source_before

        assert snapshot(existing_report) == report_before

        print("C18 Export retry: PASS")

    assert not root.exists()

    print("C19 Failure fixture cleanup: PASS")


# ==========================================
# PROTECTED PATH VALIDATION
# ==========================================

def check_protected_paths():

    with TemporaryDirectory() as temp_dir:

        root = Path(temp_dir)

        storage_dir = root / "storage"
        storage_dir.mkdir()

        protected_paths = (
            storage_dir,
            storage_dir / "reports",
            root / "storage" / ".." / "storage" / "reports",
            PROJECT_ROOT
            / "experiments"
            / "scaling_results"
            / "docker_storage"
            / "cli_test_report",
            PROJECT_ROOT
            / "experiments"
            / "offset_results"
            / "storage"
            / "cli_test_report",
            PROJECT_ROOT
            / "kafka"
            / "kafka-data"
            / "cli_test_report"
        )

        for output_dir in protected_paths:

            try:

                stats.validate_output_directory(
                    storage_dir,
                    output_dir
                )

            except ValueError as error:

                assert "protected storage" in str(error)

            else:

                raise AssertionError(
                    "Protected path accepted: "
                    + str(output_dir)
                )

        print("C20 Protected path validation: PASS")

        allowed = stats.validate_output_directory(
            storage_dir,
            root / "allowed_report"
        )

        assert allowed == (
            root / "allowed_report"
        ).resolve()

        assert not allowed.exists()

        print("C21 Safe path validation: PASS")

        assert list(storage_dir.iterdir()) == []

        print("C22 Path validation is read-only: PASS")


def main():

    if len(sys.argv) != 2:

        raise SystemExit(
            "Usage: check_storage_statistics_cli.py "
            "EXISTING_CLI_TEST_DIR"
        )

    print("=" * 65)
    print("EEWS - STORAGE STATISTICS CLI INTEGRATION")
    print("=" * 65)

    check_existing_reports(sys.argv[1])

    check_mixed_cli()

    check_export_failure()

    check_protected_paths()

    print("-" * 65)

    print("Total checks: 22")
    print("Passed: 22")
    print("Failed: 0")
    print("Storage statistics CLI integration: PASS")


if __name__ == "__main__":
    main()