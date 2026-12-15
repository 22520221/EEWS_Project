import json
import sys

from pathlib import Path
from tempfile import TemporaryDirectory


PROJECT_ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(PROJECT_ROOT))


from experiments.validate_offset_storage import (
    iter_validation_results,
    RecordValidationResult,
    FileValidationResult
)

from experiments.offset_storage_statistics import (
    MessageStatistics,
    update_event_statistics,
    update_run_statistics,
    update_validation_statistics
)


TARGET_RUN_ID = "A7F29C10"

OTHER_RUN_ID = "B8E39D20"


# ==========================================
# CREATE TEST DATA
# ==========================================

def make_record(
    run_id,
    sequence,
    amplitude=0.8
):

    return {
        "schema_version": "1.0",
        "event_type": "archive.event",
        "event_id": f"{run_id}-{sequence:06d}",
        "run_id": run_id,
        "sequence": sequence,
        "station_id": "STA001",
        "timestamp": "2026-12-14T02:00:00Z",
        "latitude": 10.772,
        "longitude": 106.698,
        "amplitude": amplitude,
        "sampling_rate": 100,
        "channel": "HHZ",
        "data_source": "simulation",
        "archived_at": "2026-12-14T02:00:01Z"
    }


def write_records(file_path, records):

    with file_path.open(
        "w",
        encoding="utf-8"
    ) as file:

        for record in records:

            file.write(
                json.dumps(
                    record,
                    ensure_ascii=False,
                    allow_nan=False
                ) + "\n"
            )


# ==========================================
# INTEGRATION TEST
# ==========================================

def main():

    print("=" * 60)
    print("EEWS - VALIDATION STATISTICS INTEGRATION")
    print("=" * 60)

    with TemporaryDirectory() as temp_dir:

        storage_dir = Path(temp_dir)

        worker01 = storage_dir / "worker01.jsonl"

        worker02 = storage_dir / "worker02.jsonl"

        # Valid record with an unknown field
        warning_record = make_record(
            TARGET_RUN_ID,
            2
        )

        warning_record["extra_test_field"] = True

        # Invalid record without Event ID
        missing_event = make_record(
            TARGET_RUN_ID,
            4
        )

        del missing_event["event_id"]

        # Create first JSONL file
        write_records(
            worker01,
            [
                make_record(TARGET_RUN_ID, 1),
                warning_record,
                make_record(OTHER_RUN_ID, 1)
            ]
        )

        # Create second JSONL file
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

        # Add malformed JSON
        with worker02.open(
            "a",
            encoding="utf-8"
        ) as file:

            file.write("{invalid json}\n")

        # Preserve original fixture content
        before = {
            path.name: path.read_bytes()
            for path in storage_dir.glob("*.jsonl")
        }

        statistics = MessageStatistics(
            TARGET_RUN_ID
        )

        # Process validation results
        for result in iter_validation_results(
            storage_dir,
            TARGET_RUN_ID
        ):

            update_validation_statistics(
                statistics,
                result
            )

            if isinstance(
                result,
                RecordValidationResult
            ):

                update_event_statistics(
                    statistics,
                    result
                )

                update_run_statistics(
                    statistics,
                    result
                )

            elif not isinstance(
                result,
                FileValidationResult
            ):

                raise TypeError(
                    "Unexpected validation result"
                )

        s = statistics

        # ==================================
        # CHECK 1: RECORD CLASSIFICATION
        # ==================================

        assert s.total_records == 7

        assert s.in_scope_records == 5

        assert s.valid_records == 3

        assert s.invalid_records == 3

        assert s.in_scope_invalid_records == 2

        assert s.excluded_records == 1

        assert s.unresolved_records == 1

        assert s.unattributed_invalid_records == 1

        print("C01 Record classification: PASS")

        # ==================================
        # CHECK 2: EVENT STATISTICS
        # ==================================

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

        # ==================================
        # CHECK 3: RUN STATISTICS
        # ==================================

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

        # ==================================
        # CHECK 4: ERROR RULES
        # ==================================

        assert s.error_rule_counts["N01"] == 1

        assert s.error_rule_counts["I01"] == 1

        assert s.error_rule_counts["J03"] == 1

        print("C04 Error rule statistics: PASS")

        # ==================================
        # CHECK 5: WARNINGS
        # ==================================

        assert s.records_with_warnings == 1

        assert s.warning_count == 1

        print("C05 Warning statistics: PASS")

        # ==================================
        # CHECK 6: NO FILE ERRORS
        # ==================================

        assert s.file_error_count == 0

        assert dict(s.file_error_counts) == {}

        assert dict(s.file_error_rule_counts) == {}

        print("C06 File error separation: PASS")

        # ==================================
        # CHECK 7: RECORD CONSISTENCY
        # ==================================

        assert s.total_records == (
            s.valid_records
            + s.invalid_records
            + s.excluded_records
        )

        assert s.in_scope_records == (
            s.valid_records
            + s.in_scope_invalid_records
        )

        assert s.invalid_records == (
            s.in_scope_invalid_records
            + s.unattributed_invalid_records
        )

        assert s.unresolved_records == (
            s.unattributed_invalid_records
        )

        print("C07 Record consistency: PASS")

        # ==================================
        # CHECK 8: EVENT CONSISTENCY
        # ==================================

        assert s.in_scope_records == (
            s.records_with_event_id
            + s.records_without_event_id
        )

        for event_id, count in s.event_id_counts.items():

            assert count == (
                s.valid_event_id_counts[event_id]
                + s.invalid_event_id_counts[event_id]
            )

        print("C08 Event consistency: PASS")

        # ==================================
        # CHECK 9: RUN CONSISTENCY
        # ==================================

        assert s.total_records == (
            sum(s.run_id_counts.values())
            + s.records_without_run_id
        )

        assert s.excluded_records == sum(
            s.excluded_run_id_counts.values()
        )

        print("C09 Run consistency: PASS")

        # ==================================
        # CHECK 10: REAL FILE ERROR RESULT
        # ==================================

        missing_storage = (
            storage_dir / "missing_directory"
        )

        error_statistics = MessageStatistics(
            TARGET_RUN_ID
        )

        file_results = list(
            iter_validation_results(
                missing_storage,
                TARGET_RUN_ID
            )
        )

        assert len(file_results) == 1

        assert isinstance(
            file_results[0],
            FileValidationResult
        )

        update_validation_statistics(
            error_statistics,
            file_results[0]
        )

        assert error_statistics.total_records == 0

        assert error_statistics.file_error_count == 1

        assert dict(
            error_statistics.file_error_rule_counts
        ) == {
            "F01": 1
        }

        assert dict(
            error_statistics.file_error_counts
        ) == {}

        assert not missing_storage.exists()

        print("C10 Real file error statistics: PASS")

        # ==================================
        # CHECK 11: FIXTURE PRESERVATION
        # ==================================

        after = {
            path.name: path.read_bytes()
            for path in storage_dir.glob("*.jsonl")
        }

        assert before == after

        print("C11 Fixture preservation: PASS")

        print("-" * 60)

        print("Total records:", s.total_records)
        print("In-scope records:", s.in_scope_records)
        print("Valid records:", s.valid_records)
        print("Invalid records:", s.invalid_records)
        print("Excluded records:", s.excluded_records)
        print("Unresolved records:", s.unresolved_records)

        print(
            "Error rules:",
            dict(sorted(s.error_rule_counts.items()))
        )

        print("Warnings:", s.warning_count)

        print("File errors:", s.file_error_count)

    # ======================================
    # CHECK 12: TEMP DIRECTORY CLEANUP
    # ======================================

    assert not storage_dir.exists()

    print("C12 Temporary directory cleanup: PASS")

    print("-" * 60)
    print("Total checks: 12")
    print("Passed: 12")
    print("Failed: 0")
    print("Validation statistics integration: PASS")


if __name__ == "__main__":

    main()