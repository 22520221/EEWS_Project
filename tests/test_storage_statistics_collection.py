import json
import unittest

from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from experiments import validate_offset_storage as validator

from experiments.offset_storage_statistics import (
    MessageStatistics,
    collect_storage_statistics,
    validate_statistics_consistency
)


TARGET_RUN_ID = "A7F29C10"
OTHER_RUN_ID = "B8E39D20"

ITERATOR_PATH = (
    "experiments.offset_storage_statistics."
    "iter_validation_results"
)


def make_record(run_id, sequence, amplitude=0.8):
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


def make_result(sequence=1, source_file="worker01.jsonl"):
    return validator.RecordValidationResult(
        source_file=source_file,
        line_number=sequence,
        event_id=f"{TARGET_RUN_ID}-{sequence:06d}",
        run_id=TARGET_RUN_ID,
        sequence=sequence,
        scope=validator.SCOPE_IN,
        classification=validator.CLASS_VALID
    )


class TestStorageStatisticsCollection(unittest.TestCase):

    def setUp(self):
        self.temp_dir = TemporaryDirectory()

        self.addCleanup(self.temp_dir.cleanup)

        self.storage_dir = Path(self.temp_dir.name)

    def collect(self):
        return collect_storage_statistics(
            self.storage_dir,
            TARGET_RUN_ID
        )

    def write_records(self, filename, records):
        path = self.storage_dir / filename

        path.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        with path.open("w", encoding="utf-8") as file:
            for record in records:
                file.write(
                    json.dumps(
                        record,
                        ensure_ascii=False,
                        allow_nan=False
                    ) + "\n"
                )

        return path

    # ======================================
    # GROUP 1: DIRECTORY AND INPUT
    # ======================================

    def test_empty_storage(self):
        s = self.collect()

        self.assertEqual(s.total_records, 0)
        self.assertEqual(s.files_with_records, 0)
        self.assertEqual(s.file_error_count, 0)
        self.assertTrue(s.scan_finished)
        self.assertTrue(s.scan_complete)

    def test_missing_storage(self):
        path = self.storage_dir / "missing"

        s = collect_storage_statistics(
            path,
            TARGET_RUN_ID
        )

        self.assertEqual(s.total_records, 0)
        self.assertEqual(s.file_error_count, 1)

        self.assertEqual(
            dict(s.file_error_rule_counts),
            {"F01": 1}
        )

        self.assertTrue(s.scan_finished)
        self.assertFalse(s.scan_complete)
        self.assertFalse(path.exists())

    def test_invalid_target_run_id(self):
        with patch(ITERATOR_PATH) as iterator:

            with self.assertRaises(ValueError):
                collect_storage_statistics(
                    self.storage_dir,
                    "INVALID"
                )

            iterator.assert_not_called()

    def test_empty_jsonl_file(self):
        self.write_records("empty.jsonl", [])

        s = self.collect()

        self.assertEqual(s.total_records, 0)
        self.assertEqual(s.files_with_records, 0)
        self.assertEqual(dict(s.file_record_counts), {})
        self.assertTrue(s.scan_complete)

    def test_non_jsonl_file_ignored(self):
        path = self.storage_dir / "notes.txt"

        path.write_text(
            "Not a JSONL record",
            encoding="utf-8"
        )

        s = self.collect()

        self.assertEqual(s.total_records, 0)
        self.assertEqual(s.files_with_records, 0)
        self.assertTrue(s.scan_complete)

    def test_string_storage_path(self):
        s = collect_storage_statistics(
            str(self.storage_dir),
            TARGET_RUN_ID
        )

        self.assertEqual(s.total_records, 0)
        self.assertTrue(s.scan_complete)

    # ======================================
    # GROUP 2: RECORD AND FILE AGGREGATION
    # ======================================

    def test_single_valid_record(self):
        self.write_records(
            "worker01.jsonl",
            [make_record(TARGET_RUN_ID, 1)]
        )

        s = self.collect()

        self.assertEqual(s.total_records, 1)
        self.assertEqual(s.valid_records, 1)
        self.assertEqual(s.unique_event_ids, 1)

        self.assertEqual(
            dict(s.file_record_counts),
            {"worker01.jsonl": 1}
        )

        self.assertTrue(s.scan_complete)

    def test_multiple_files(self):
        self.write_records(
            "worker01.jsonl",
            [
                make_record(TARGET_RUN_ID, 1),
                make_record(TARGET_RUN_ID, 2)
            ]
        )

        self.write_records(
            "worker02.jsonl",
            [make_record(TARGET_RUN_ID, 3)]
        )

        s = self.collect()

        self.assertEqual(s.total_records, 3)
        self.assertEqual(s.valid_records, 3)
        self.assertEqual(s.unique_event_ids, 3)
        self.assertEqual(s.files_with_records, 2)

        self.assertEqual(
            dict(s.file_record_counts),
            {
                "worker01.jsonl": 2,
                "worker02.jsonl": 1
            }
        )

    def test_nested_directories(self):
        self.write_records(
            "worker01/data.jsonl",
            [make_record(TARGET_RUN_ID, 1)]
        )

        self.write_records(
            "worker02/data.jsonl",
            [make_record(TARGET_RUN_ID, 2)]
        )

        s = self.collect()

        self.assertEqual(s.total_records, 2)
        self.assertEqual(s.files_with_records, 2)

        self.assertEqual(
            dict(s.file_record_counts),
            {
                "worker01/data.jsonl": 1,
                "worker02/data.jsonl": 1
            }
        )

    def test_duplicate_event_across_files(self):
        record = make_record(TARGET_RUN_ID, 1)

        self.write_records(
            "worker01.jsonl",
            [record]
        )

        self.write_records(
            "worker02.jsonl",
            [record]
        )

        s = self.collect()

        self.assertEqual(s.total_records, 2)
        self.assertEqual(s.valid_records, 2)
        self.assertEqual(s.unique_event_ids, 1)

        self.assertEqual(
            s.event_id_counts[
                f"{TARGET_RUN_ID}-000001"
            ],
            2
        )

    def test_other_run_excluded(self):
        self.write_records(
            "worker01.jsonl",
            [make_record(OTHER_RUN_ID, 1)]
        )

        s = self.collect()

        self.assertEqual(s.total_records, 1)
        self.assertEqual(s.excluded_records, 1)
        self.assertEqual(s.in_scope_records, 0)
        self.assertEqual(s.unique_event_ids, 0)

        self.assertEqual(
            dict(s.excluded_run_id_counts),
            {OTHER_RUN_ID: 1}
        )

        self.assertTrue(s.scan_complete)

    def test_invalid_record_scan_complete(self):
        self.write_records(
            "worker01.jsonl",
            [
                make_record(
                    TARGET_RUN_ID,
                    1,
                    amplitude=-1
                )
            ]
        )

        s = self.collect()

        self.assertEqual(s.total_records, 1)
        self.assertEqual(s.invalid_records, 1)
        self.assertEqual(s.file_error_count, 0)
        self.assertTrue(s.scan_complete)

    def test_malformed_json_counted(self):
        path = self.storage_dir / "worker01.jsonl"

        path.write_text(
            "{invalid json}\n",
            encoding="utf-8"
        )

        s = self.collect()

        self.assertEqual(s.total_records, 1)
        self.assertEqual(s.unresolved_records, 1)
        self.assertEqual(s.invalid_records, 1)

        self.assertEqual(
            dict(s.file_record_counts),
            {"worker01.jsonl": 1}
        )

        self.assertTrue(s.scan_complete)

    def test_repeated_scan_independent(self):
        path = self.write_records(
            "worker01.jsonl",
            [make_record(TARGET_RUN_ID, 1)]
        )

        before = path.read_bytes()

        first = self.collect()
        second = self.collect()

        self.assertIsNot(first, second)

        self.assertEqual(
            first.to_dict(),
            second.to_dict()
        )

        first.file_record_counts.clear()

        self.assertEqual(second.total_records, 1)
        self.assertEqual(second.files_with_records, 1)

        self.assertEqual(
            path.read_bytes(),
            before
        )

    # ======================================
    # GROUP 3: ERROR HANDLING AND GENERATOR
    # ======================================

    def test_partial_results_with_file_error(self):
        def results():
            yield make_result(1, "worker01.jsonl")

            yield validator.FileValidationResult(
                source_file="worker01.jsonl",
                errors=(
                    validator.ValidationIssue(
                        "F03",
                        "Simulated read failure"
                    ),
                )
            )

            yield make_result(2, "worker02.jsonl")

        with patch(
            ITERATOR_PATH,
            return_value=results()
        ) as iterator:

            s = self.collect()

            iterator.assert_called_once_with(
                self.storage_dir,
                TARGET_RUN_ID
            )

        self.assertEqual(s.total_records, 2)
        self.assertEqual(s.valid_records, 2)
        self.assertEqual(s.file_error_count, 1)

        self.assertEqual(
            dict(s.file_record_counts),
            {
                "worker01.jsonl": 1,
                "worker02.jsonl": 1
            }
        )

        self.assertEqual(
            dict(s.file_error_counts),
            {"worker01.jsonl": 1}
        )

        self.assertEqual(
            dict(s.file_error_rule_counts),
            {"F03": 1}
        )

        self.assertTrue(s.scan_finished)
        self.assertFalse(s.scan_complete)

    def test_unexpected_result_rejected(self):
        def results():
            yield {}

        with patch(
            ITERATOR_PATH,
            return_value=results()
        ):
            with self.assertRaises(TypeError):
                self.collect()

    def test_missing_source_file_rejected(self):
        def results():
            yield make_result(
                source_file=""
            )

        with patch(
            ITERATOR_PATH,
            return_value=results()
        ):
            with self.assertRaises(ValueError):
                self.collect()

    def test_unexpected_exception_propagates(self):
        def results():
            yield make_result()

            raise RuntimeError(
                "Unexpected iterator failure"
            )

        with patch(
            ITERATOR_PATH,
            return_value=results()
        ):
            with self.assertRaisesRegex(
                RuntimeError,
                "Unexpected iterator failure"
            ):
                self.collect()

    def test_generator_closed_on_failure(self):
        closed = []

        def results():
            try:
                yield make_result()

                yield {}

                yield make_result(2)

            finally:
                closed.append(True)

        with patch(
            ITERATOR_PATH,
            return_value=results()
        ):
            with self.assertRaises(TypeError):
                self.collect()

        self.assertEqual(closed, [True])


class TestStatisticsConsistency(unittest.TestCase):

    def setUp(self):
        self.statistics = MessageStatistics(
            TARGET_RUN_ID
        )

    # ======================================
    # GROUP 4: COUNTER CONSISTENCY
    # ======================================

    def test_empty_statistics_consistent(self):
        validate_statistics_consistency(
            self.statistics
        )

    def test_record_classification_mismatch(self):
        self.statistics.valid_records = 1

        with self.assertRaisesRegex(
            ValueError,
            "Record classification"
        ):
            validate_statistics_consistency(
                self.statistics
            )

    def test_event_count_mismatch(self):
        self.statistics.event_id_counts[
            f"{TARGET_RUN_ID}-000001"
        ] = 1

        with self.assertRaisesRegex(
            ValueError,
            "Event ID classification"
        ):
            validate_statistics_consistency(
                self.statistics
            )

    def test_run_count_mismatch(self):
        self.statistics.run_id_counts[
            TARGET_RUN_ID
        ] = 1

        with self.assertRaisesRegex(
            ValueError,
            "Run ID coverage"
        ):
            validate_statistics_consistency(
                self.statistics
            )

    def test_file_count_mismatch(self):
        self.statistics.file_record_counts[
            "worker01.jsonl"
        ] = 1

        with self.assertRaisesRegex(
            ValueError,
            "File record coverage"
        ):
            validate_statistics_consistency(
                self.statistics
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)