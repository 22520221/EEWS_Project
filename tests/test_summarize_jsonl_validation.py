import csv
import io
import hashlib
import unittest

from pathlib import Path
from tempfile import TemporaryDirectory
from contextlib import redirect_stdout
from unittest.mock import patch

from experiments import summarize_jsonl_validation as summary


class TestSummaryValidation(unittest.TestCase):

    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)

        self.root = Path(temp.name)

        self.log = self.root / "unit_tests.log"
        self.spec = self.root / "specification.md"

        self.snapshots = self.root / "snapshots"
        self.snapshots.mkdir()

        self.baseline = (
            self.snapshots / "baseline.log"
        )

        self.main_storage = self.root / "main"
        self.main_storage.mkdir()

        self.test_storage = self.root / "test"
        self.test_storage.mkdir()

        self.output = self.root / "summary.csv"

        replacements = {
            "LOG_FILE": self.log,
            "SPEC_FILE": self.spec,
            "SNAPSHOT_DIR": self.snapshots,
            "BASELINE_FILE": self.baseline,
            "MAIN_STORAGE": self.main_storage,
            "TEST_STORAGE": self.test_storage,
            "OUTPUT_FILE": self.output,
        }

        patcher = patch.multiple(
            summary,
            **replacements
        )

        patcher.start()
        self.addCleanup(patcher.stop)

    def make_test_log(self):
        lines = []

        for group, count in (
            summary.EXPECTED_TEST_GROUPS.items()
        ):
            for index in range(count):
                method = f"test_case_{index:03d}"

                lines.append(
                    f"{method} "
                    f"(test_offset_storage_validation."
                    f"{group}.{method}) ... ok"
                )

        lines.extend([
            "",
            "-" * 70,
            "Ran 120 tests in 0.100s",
            "",
            "OK"
        ])

        self.log.write_text(
            "\n".join(lines),
            encoding="utf-8"
        )

        return lines

    def make_specification(self):
        sections = [
            f"## {name}"
            for name in sorted(
                summary.EXPECTED_SECTIONS
            )
        ]

        rules = sorted(
            summary.EXPECTED_RULE_IDS
        )

        self.spec.write_text(
            "\n".join(sections + rules),
            encoding="utf-8"
        )

    def make_main_storage(self):
        for index in range(5):
            path = (
                self.main_storage
                / f"worker{index}.jsonl"
            )

            path.write_bytes(b"{}\n")

        for index in range(3):
            path = (
                self.main_storage
                / f"metadata{index}.txt"
            )

            path.write_bytes(b"metadata")

        lines = []

        for path in sorted(
            self.main_storage.iterdir()
        ):
            digest = hashlib.sha256(
                path.read_bytes()
            ).hexdigest()

            lines.append(
                f"{digest}  {path.name}"
            )

        self.baseline.write_text(
            "\n".join(lines) + "\n",
            encoding="utf-8"
        )

    def make_snapshots(self):
        self.make_main_storage()

        for name in (
            summary.EXPECTED_SNAPSHOT_NAMES
        ):
            path = self.snapshots / name

            path.write_bytes(
                self.baseline.read_bytes()
            )

    def test_valid_unit_test_log(self):
        self.make_test_log()

        passed, _ = (
            summary.check_unit_test_log()
        )

        self.assertTrue(passed)

    def test_missing_unit_test_log(self):
        rows = summary.run_checks()

        result = next(
            row for row in rows
            if row["check_id"] == "C01"
        )

        self.assertEqual(
            result["status"],
            "FAIL"
        )

    def test_failed_unit_test_log(self):
        self.log.write_text(
            "Ran 120 tests\nFAILED (failures=1)",
            encoding="utf-8"
        )

        passed, _ = (
            summary.check_unit_test_log()
        )

        self.assertFalse(passed)

    def test_missing_unit_test(self):
        lines = self.make_test_log()

        del lines[0]

        self.log.write_text(
            "\n".join(lines),
            encoding="utf-8"
        )

        passed, _ = (
            summary.check_unit_test_count()
        )

        self.assertFalse(passed)

    def test_duplicate_unit_test(self):
        lines = self.make_test_log()

        lines[1] = lines[0]

        self.log.write_text(
            "\n".join(lines),
            encoding="utf-8"
        )

        passed, details = (
            summary.check_unit_test_count()
        )

        self.assertFalse(passed)

        self.assertIn(
            "Unique tests: 119",
            details
        )

    def test_invalid_test_groups(self):
        self.make_test_log()

        text = self.log.read_text(
            encoding="utf-8"
        )

        text = text.replace(
            "TestFixtures",
            "UnknownTestGroup"
        )

        self.log.write_text(
            text,
            encoding="utf-8"
        )

        passed, _ = (
            summary.check_unit_test_groups()
        )

        self.assertFalse(passed)

    def test_missing_specification_section(self):
        self.make_specification()

        text = self.spec.read_text(
            encoding="utf-8"
        )

        text = text.replace(
            "## Purpose\n",
            ""
        )

        self.spec.write_text(
            text,
            encoding="utf-8"
        )

        passed, _ = (
            summary.check_specification()
        )

        self.assertFalse(passed)

    def test_missing_validation_rule(self):
        self.make_specification()

        text = self.spec.read_text(
            encoding="utf-8"
        )

        text = text.replace(
            "F01\n",
            ""
        )

        self.spec.write_text(
            text,
            encoding="utf-8"
        )

        passed, details = (
            summary.check_validation_rules()
        )

        self.assertFalse(passed)
        self.assertIn("F01", details)

    def test_missing_snapshot(self):
        self.make_snapshots()

        name = sorted(
            summary.EXPECTED_SNAPSHOT_NAMES
        )[0]

        (self.snapshots / name).unlink()

        passed, _ = (
            summary.check_snapshot_inventory()
        )

        self.assertFalse(passed)

    def test_modified_snapshot(self):
        self.make_snapshots()

        name = sorted(
            summary.EXPECTED_SNAPSHOT_NAMES
        )[0]

        (self.snapshots / name).write_bytes(
            b"modified snapshot"
        )

        passed, details = (
            summary.check_snapshot_consistency()
        )

        self.assertFalse(passed)

        self.assertIn(
            "6/7",
            details
        )

    def test_invalid_snapshot_hash(self):
        self.baseline.write_text(
            "invalid_hash  worker.jsonl\n",
            encoding="utf-8"
        )

        rows = summary.run_checks()

        result = next(
            row for row in rows
            if row["check_id"] == "C08"
        )

        self.assertEqual(
            result["status"],
            "FAIL"
        )

        self.assertIn(
            "ValueError",
            result["details"]
        )

    def test_duplicate_snapshot_path(self):
        line = (
            "a" * 64
            + "  worker.jsonl\n"
        )

        self.baseline.write_text(
            line + line,
            encoding="utf-8"
        )

        with self.assertRaisesRegex(
            ValueError,
            "Duplicate snapshot path"
        ):
            summary.parse_snapshot(
                self.baseline
            )

    def test_changed_storage_file(self):
        self.make_main_storage()

        path = (
            self.main_storage
            / "worker0.jsonl"
        )

        path.write_bytes(b'{"changed":true}\n')

        passed, details = (
            summary.check_current_main_storage()
        )

        self.assertFalse(passed)

        self.assertIn(
            "Changed: ['worker0.jsonl']",
            details
        )

    def test_missing_storage_file(self):
        self.make_main_storage()

        path = (
            self.main_storage
            / "worker0.jsonl"
        )

        path.unlink()

        passed, details = (
            summary.check_current_main_storage()
        )

        self.assertFalse(passed)

        self.assertIn(
            "Missing: ['worker0.jsonl']",
            details
        )

    def test_unexpected_storage_file(self):
        self.make_main_storage()

        path = (
            self.main_storage
            / "unexpected.jsonl"
        )

        path.write_bytes(b"{}\n")

        passed, details = (
            summary.check_current_main_storage()
        )

        self.assertFalse(passed)

        self.assertIn(
            "Unexpected: ['unexpected.jsonl']",
            details
        )

    def test_invalid_historical_inventory(self):
        self.make_main_storage()

        passed, details = (
            summary.check_historical_inventory()
        )

        self.assertFalse(passed)

        self.assertIn(
            "JSONL files: 5",
            details
        )

        self.assertIn(
            "Lines: 5",
            details
        )

    def test_nonempty_test_storage(self):
        path = (
            self.test_storage
            / "unexpected.jsonl"
        )

        path.write_bytes(b"{}\n")

        passed, details = (
            summary.check_test_storage()
        )

        self.assertFalse(passed)

        self.assertIn(
            "Test storage files: 1",
            details
        )

    def test_missing_implementation_files(self):
        empty_root = self.root / "empty"
        empty_root.mkdir()

        with patch.multiple(
            summary,
            BASE_DIR=empty_root,
            PROJECT_ROOT=empty_root
        ):
            passed, details = (
                summary.check_implementation_files()
            )

        self.assertFalse(passed)

        self.assertIn(
            "validate_offset_storage.py",
            details
        )

        self.assertIn(
            "test_offset_storage_validation.py",
            details
        )

    def test_overall_pass(self):
        checks = [
            (
                "C01",
                "Example check",
                lambda: (True, "Valid evidence")
            )
        ]

        with patch.object(
            summary,
            "CHECKS",
            checks
        ):
            with redirect_stdout(io.StringIO()):
                exit_code = summary.main()

        self.assertEqual(exit_code, 0)

        with self.output.open(
            encoding="utf-8",
            newline=""
        ) as file:
            rows = list(csv.DictReader(file))

        self.assertEqual(len(rows), 1)

        self.assertEqual(
            rows[0]["status"],
            "PASS"
        )

    def test_overall_fail(self):
        checks = [
            (
                "C01",
                "Valid check",
                lambda: (True, "Valid evidence")
            ),
            (
                "C02",
                "Invalid check",
                lambda: (False, "Invalid evidence")
            )
        ]

        with patch.object(
            summary,
            "CHECKS",
            checks
        ):
            with redirect_stdout(io.StringIO()):
                exit_code = summary.main()

        self.assertEqual(exit_code, 1)

        with self.output.open(
            encoding="utf-8",
            newline=""
        ) as file:
            rows = list(csv.DictReader(file))

        self.assertEqual(len(rows), 2)

        self.assertEqual(
            [row["status"] for row in rows],
            ["PASS", "FAIL"]
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)