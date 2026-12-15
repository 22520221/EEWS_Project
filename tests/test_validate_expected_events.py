import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from experiments.validate_expected_events import (
    load_expected_events,
    compare_expected_events,
)

from experiments.offset_storage_statistics import (
    collect_storage_statistics,
)

from check_validation_statistics_integration import (
    make_record,
    write_records,
    TARGET_RUN_ID,
    OTHER_RUN_ID,
)


class TestExpectedEventValidation(unittest.TestCase):

    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)

        self.root = Path(self.temp.name)

        self.storage = self.root / "storage"
        self.storage.mkdir()

        self.expected_csv = self.root / "events.csv"

    def event_id(self, sequence):
        return f"{TARGET_RUN_ID}-{sequence:06d}"

    def write_expected(self, sequences):
        lines = ["event_id,run_id,sequence"]

        for sequence in sequences:
            lines.append(
                f"{self.event_id(sequence)},"
                f"{TARGET_RUN_ID},{sequence}"
            )

        self.expected_csv.write_text(
            "\n".join(lines) + "\n",
            encoding="utf-8"
        )

    def compare(self, sequences, records):
        self.write_expected(sequences)

        write_records(
            self.storage / "worker01.jsonl",
            records
        )

        expected = load_expected_events(
            self.expected_csv,
            TARGET_RUN_ID
        )

        statistics = collect_storage_statistics(
            self.storage,
            TARGET_RUN_ID
        )

        return compare_expected_events(
            expected,
            statistics
        )

    def test_complete(self):
        report = self.compare(
            [1, 2, 3],
            [
                make_record(TARGET_RUN_ID, i)
                for i in [1, 2, 3]
            ]
        )

        self.assertEqual(
            report["identity_schema_status"], "PASS"
        )
        self.assertEqual(report["completeness_percent"], 100)
        self.assertEqual(report["message_loss_percent"], 0)
        self.assertIsNone(report["payload_mismatch_records"])

    def test_missing(self):
        report = self.compare(
            [1, 2],
            [make_record(TARGET_RUN_ID, 1)]
        )

        self.assertEqual(report["missing_event_ids"], 1)
        self.assertEqual(report["completeness_percent"], 50)
        self.assertEqual(report["message_loss_percent"], 50)
        self.assertEqual(report["identity_schema_status"], "FAIL")

    def test_duplicate(self):
        report = self.compare(
            [1],
            [
                make_record(TARGET_RUN_ID, 1)
                for _ in range(3)
            ]
        )

        self.assertEqual(report["duplicate_event_ids"], 1)
        self.assertEqual(report["duplicate_records"], 2)
        self.assertEqual(report["identity_schema_status"], "FAIL")

    def test_unexpected(self):
        report = self.compare(
            [1],
            [
                make_record(TARGET_RUN_ID, 1),
                make_record(TARGET_RUN_ID, 2)
            ]
        )

        self.assertEqual(report["unexpected_event_ids"], 1)
        self.assertEqual(report["identity_schema_status"], "FAIL")

    def test_invalid(self):
        record = make_record(TARGET_RUN_ID, 1)
        record["amplitude"] = -1

        report = self.compare([1], [record])

        self.assertEqual(report["invalid_records"], 1)
        self.assertEqual(report["completeness_percent"], 100)

        self.assertEqual(
            report["schema_valid_completeness_percent"], 0
        )

        self.assertEqual(report["identity_schema_status"], "FAIL")

    def test_other_run_excluded(self):
        report = self.compare(
            [1],
            [
                make_record(TARGET_RUN_ID, 1),
                make_record(OTHER_RUN_ID, 1)
            ]
        )

        self.assertEqual(report["actual_records"], 1)

        self.assertEqual(
            report["diagnostics"]["excluded_other_run_records"],
            1
        )

        self.assertEqual(report["identity_schema_status"], "PASS")

    def test_empty_expected(self):
        report = self.compare([], [])

        self.assertIsNone(report["completeness_percent"])
        self.assertIsNone(report["message_loss_percent"])
        self.assertEqual(report["identity_schema_status"], "PASS")

    def test_empty_expected_with_actual(self):
        report = self.compare(
            [],
            [make_record(TARGET_RUN_ID, 1)]
        )

        self.assertEqual(report["unexpected_event_ids"], 1)
        self.assertEqual(report["identity_schema_status"], "FAIL")

    def test_duplicate_expected_rejected(self):
        self.write_expected([1, 1])

        with self.assertRaises(ValueError):
            load_expected_events(
                self.expected_csv,
                TARGET_RUN_ID
            )

    def test_incomplete_scan(self):
        statistics = collect_storage_statistics(
            self.root / "missing_storage",
            TARGET_RUN_ID
        )

        report = compare_expected_events(
            set(),
            statistics
        )

        self.assertFalse(report["scan_complete"])
        self.assertEqual(report["identity_schema_status"], "FAIL")

    def test_unattributed_invalid_record(self):
        source = self.storage / "worker01.jsonl"
        source.write_bytes(b"{invalid json}\n")

        statistics = collect_storage_statistics(
            self.storage,
            TARGET_RUN_ID
        )

        report = compare_expected_events(
            set(),
            statistics
        )

        self.assertEqual(
            report["diagnostics"]["unattributed_invalid_records"],
            1
        )

        self.assertEqual(report["identity_schema_status"], "FAIL")


if __name__ == "__main__":
    unittest.main()