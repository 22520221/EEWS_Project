import sys

from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch


PROJECT_ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(PROJECT_ROOT))


from experiments import validate_offset_storage as validator

from experiments.offset_storage_statistics import (
    collect_storage_statistics,
    validate_statistics_consistency
)

from check_validation_statistics_integration import (
    make_record,
    write_records,
    TARGET_RUN_ID,
    OTHER_RUN_ID
)


def snapshot(storage_dir):
    return {
        path.relative_to(storage_dir).as_posix():
        path.read_bytes()
        for path in storage_dir.rglob("*")
        if path.is_file()
    }


# ==========================================
# SCENARIO 1: MIXED JSONL RECORDS
# ==========================================

def check_mixed_records():

    with TemporaryDirectory() as temp_dir:

        storage_dir = Path(temp_dir)

        worker01 = storage_dir / "worker01.jsonl"
        worker02 = storage_dir / "worker02.jsonl"
        empty_file = storage_dir / "empty.jsonl"

        warning_record = make_record(
            TARGET_RUN_ID,
            2
        )

        warning_record["extra_test_field"] = True

        missing_event = make_record(
            TARGET_RUN_ID,
            4
        )

        del missing_event["event_id"]

        write_records(
            worker01,
            [
                make_record(TARGET_RUN_ID, 1),
                warning_record,
                make_record(OTHER_RUN_ID, 1)
            ]
        )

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

        empty_file.touch()

        before = snapshot(storage_dir)

        # Execute the complete aggregation
        s = collect_storage_statistics(
            storage_dir,
            TARGET_RUN_ID
        )

        # C01: Record classification
        assert s.total_records == 7
        assert s.in_scope_records == 5
        assert s.valid_records == 3
        assert s.invalid_records == 3
        assert s.in_scope_invalid_records == 2
        assert s.excluded_records == 1
        assert s.unresolved_records == 1
        assert s.unattributed_invalid_records == 1

        print("C01 Record classification: PASS")

        # C02: Event ID statistics
        assert s.unique_event_ids == 3
        assert s.records_with_event_id == 4
        assert s.records_without_event_id == 1

        assert dict(s.event_id_counts) == {
            f"{TARGET_RUN_ID}-000001": 2,
            f"{TARGET_RUN_ID}-000002": 1,
            f"{TARGET_RUN_ID}-000003": 1
        }

        assert dict(s.valid_event_id_counts) == {
            f"{TARGET_RUN_ID}-000001": 2,
            f"{TARGET_RUN_ID}-000002": 1
        }

        assert dict(s.invalid_event_id_counts) == {
            f"{TARGET_RUN_ID}-000003": 1
        }

        print("C02 Event ID statistics: PASS")

        # C03: Run ID statistics
        assert s.unique_run_ids == 2

        assert dict(s.run_id_counts) == {
            TARGET_RUN_ID: 5,
            OTHER_RUN_ID: 1
        }

        assert s.records_without_run_id == 1

        assert dict(s.excluded_run_id_counts) == {
            OTHER_RUN_ID: 1
        }

        print("C03 Run ID statistics: PASS")

        # C04: Validation diagnostics
        assert dict(s.error_rule_counts) == {
            "I01": 1,
            "I08": 2,
            "J03": 1,
            "N01": 1,
            "S03": 1
        }

        assert s.records_with_warnings == 1
        assert s.warning_count == 1

        print("C04 Validation diagnostics: PASS")

        # C05: File record statistics
        assert dict(s.file_record_counts) == {
            "worker01.jsonl": 3,
            "worker02.jsonl": 4
        }

        assert s.files_with_records == 2

        assert "empty.jsonl" not in (
            s.file_record_counts
        )

        print("C05 File record statistics: PASS")

        # C06: Scan status
        assert s.file_error_count == 0
        assert s.scan_finished is True
        assert s.scan_complete is True

        validate_statistics_consistency(s)

        print("C06 Scan status and consistency: PASS")

        # C07: Preserve source files
        assert snapshot(storage_dir) == before

        print("C07 Mixed fixture preservation: PASS")

        print("Mixed records:", s.total_records)
        print("File counts:", dict(s.file_record_counts))
        print("Scan complete:", s.scan_complete)

    assert not storage_dir.exists()

    print("C08 Mixed fixture cleanup: PASS")


# ==========================================
# SCENARIO 2: PARTIAL FILE READ FAILURE
# ==========================================

def check_partial_read_failure():

    with TemporaryDirectory() as temp_dir:

        storage_dir = Path(temp_dir)

        worker01 = storage_dir / "worker01.jsonl"
        worker02 = storage_dir / "worker02.jsonl"

        write_records(
            worker01,
            [
                make_record(TARGET_RUN_ID, 1),
                make_record(TARGET_RUN_ID, 2),
                make_record(TARGET_RUN_ID, 3)
            ]
        )

        write_records(
            worker02,
            [
                make_record(TARGET_RUN_ID, 4),
                make_record(TARGET_RUN_ID, 5)
            ]
        )

        before = snapshot(storage_dir)

        original_reader = validator.iter_jsonl_file

        injected_errors = []
        read_files = []

        def failing_reader(*args, **kwargs):

            reader = original_reader(
                *args,
                **kwargs
            )

            try:

                for source_line in reader:

                    filename = source_line.source_file

                    if filename not in read_files:
                        read_files.append(filename)

                    if (
                        filename == "worker01.jsonl"
                        and source_line.line_number == 3
                    ):

                        injected_errors.append(filename)

                        raise OSError(
                            "Simulated JSONL read failure"
                        )

                    yield source_line

            finally:

                reader.close()

        # Patch the low-level JSONL reader.
        # Keep the real validator and collector.
        with patch.object(
            validator,
            "iter_jsonl_file",
            side_effect=failing_reader
        ):

            s = collect_storage_statistics(
                storage_dir,
                TARGET_RUN_ID
            )

        # C09: Confirm error injection
        assert injected_errors == [
            "worker01.jsonl"
        ]

        print("C09 Read error injection: PASS")

        # C10: Continue reading the next file
        assert read_files == [
            "worker01.jsonl",
            "worker02.jsonl"
        ]

        print("C10 Continue to next file: PASS")

        # C11: Preserve successfully read records
        assert s.total_records == 4
        assert s.in_scope_records == 4
        assert s.valid_records == 4
        assert s.invalid_records == 0
        assert s.unique_event_ids == 4

        assert dict(s.event_id_counts) == {
            f"{TARGET_RUN_ID}-000001": 1,
            f"{TARGET_RUN_ID}-000002": 1,
            f"{TARGET_RUN_ID}-000004": 1,
            f"{TARGET_RUN_ID}-000005": 1
        }

        assert dict(s.run_id_counts) == {
            TARGET_RUN_ID: 4
        }

        print("C11 Partial record aggregation: PASS")

        # C12: File record statistics
        assert dict(s.file_record_counts) == {
            "worker01.jsonl": 2,
            "worker02.jsonl": 2
        }

        assert s.files_with_records == 2

        print("C12 Partial file statistics: PASS")

        # C13: File error statistics
        assert s.file_error_count == 1

        assert dict(s.file_error_counts) == {
            "worker01.jsonl": 1
        }

        assert dict(s.file_error_rule_counts) == {
            "F03": 1
        }

        assert dict(s.error_rule_counts) == {}

        print("C13 File error statistics: PASS")

        # C14: Incomplete scan status
        assert s.scan_finished is True
        assert s.scan_complete is False

        validate_statistics_consistency(s)

        print("C14 Incomplete scan status: PASS")

        # C15: Scan again without injected errors
        recovered = collect_storage_statistics(
            storage_dir,
            TARGET_RUN_ID
        )

        assert recovered.total_records == 5
        assert recovered.valid_records == 5
        assert recovered.unique_event_ids == 5
        assert recovered.file_error_count == 0
        assert recovered.scan_complete is True

        assert dict(recovered.file_record_counts) == {
            "worker01.jsonl": 3,
            "worker02.jsonl": 2
        }

        print("C15 Clean rescan: PASS")

        # C16: Preserve source files
        assert snapshot(storage_dir) == before

        print("C16 Failure fixture preservation: PASS")

        print("Partial records:", s.total_records)
        print("File errors:", s.file_error_count)
        print("Scan finished:", s.scan_finished)
        print("Scan complete:", s.scan_complete)
        print("Clean rescan records:", recovered.total_records)

    assert not storage_dir.exists()

    print("C17 Failure fixture cleanup: PASS")


def main():

    print("=" * 60)
    print("EEWS - STORAGE STATISTICS COLLECTION")
    print("=" * 60)

    print("SCENARIO 1: MIXED RECORDS")
    check_mixed_records()

    print("-" * 60)

    print("SCENARIO 2: PARTIAL READ FAILURE")
    check_partial_read_failure()

    print("-" * 60)

    print("Total checks: 17")
    print("Passed: 17")
    print("Failed: 0")
    print("Storage statistics collection: PASS")


if __name__ == "__main__":
    main()