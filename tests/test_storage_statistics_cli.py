import csv
import io
import json
import sys
import unittest

from contextlib import redirect_stdout, redirect_stderr
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch


PROJECT_ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(PROJECT_ROOT))


from experiments import offset_storage_statistics as stats


TARGET_RUN_ID = "A7F29C10"
OTHER_RUN_ID = "B8E39D20"

EVENT_1 = f"{TARGET_RUN_ID}-000001"
EVENT_2 = f"{TARGET_RUN_ID}-000002"
EVENT_3 = f"{TARGET_RUN_ID}-000003"


REPORT_NAMES = {
    "message_statistics.json",
    "message_statistics.csv",
    "event_id_statistics.csv",
    "run_id_statistics.csv",
    "file_statistics.csv",
    "error_rule_statistics.csv"
}


class TestArgumentParser(unittest.TestCase):

    def setUp(self):

        self.valid_args = [
            "--storage-dir",
            "storage",
            "--run-id",
            TARGET_RUN_ID,
            "--output-dir",
            "reports"
        ]

    def assert_parser_error(self, arguments):

        stderr = io.StringIO()

        with redirect_stderr(stderr):

            with self.assertRaises(SystemExit) as ctx:

                stats.parse_cli_arguments(arguments)

        self.assertEqual(ctx.exception.code, 2)

        self.assertIn(
            "error:",
            stderr.getvalue()
        )

        return stderr.getvalue()

    def test_valid_arguments(self):

        args = stats.parse_cli_arguments(
            self.valid_args
        )

        self.assertEqual(
            args.storage_dir,
            Path("storage")
        )

        self.assertEqual(
            args.run_id,
            TARGET_RUN_ID
        )

        self.assertEqual(
            args.output_dir,
            Path("reports")
        )

    def test_help_argument(self):

        stdout = io.StringIO()

        with redirect_stdout(stdout):

            with self.assertRaises(SystemExit) as ctx:

                stats.parse_cli_arguments(["--help"])

        self.assertEqual(ctx.exception.code, 0)

        output = stdout.getvalue()

        for option in (
            "--storage-dir",
            "--run-id",
            "--output-dir"
        ):

            self.assertIn(option, output)

    def test_missing_all_arguments(self):

        self.assert_parser_error([])

    def test_missing_required_argument(self):

        for index in (0, 2, 4):

            with self.subTest(
                option=self.valid_args[index]
            ):

                arguments = (
                    self.valid_args[:index]
                    + self.valid_args[index + 2:]
                )

                self.assert_parser_error(arguments)

    def test_invalid_run_id(self):

        invalid_ids = (
            "",
            "INVALID",
            "A7F29C1",
            "A7F29C100",
            "G7F29C10",
            "A7F29C1!",
            " A7F29C10"
        )

        for run_id in invalid_ids:

            with self.subTest(run_id=run_id):

                arguments = self.valid_args.copy()

                arguments[3] = run_id

                output = self.assert_parser_error(
                    arguments
                )

                self.assertIn(
                    "Invalid Run ID",
                    output
                )

    def test_lowercase_run_id_rejected(self):

        arguments = self.valid_args.copy()

        arguments[3] = TARGET_RUN_ID.lower()

        self.assert_parser_error(arguments)

    def test_unknown_argument_rejected(self):

        arguments = (
            self.valid_args
            + ["--unknown"]
        )

        self.assert_parser_error(arguments)

    def test_abbreviated_argument_rejected(self):

        arguments = self.valid_args.copy()

        arguments[0] = "--storage"

        self.assert_parser_error(arguments)

class TestCSVValueFormatting(unittest.TestCase):

    def test_true_value(self):

        self.assertEqual(
            stats.format_csv_value(True),
            "true"
        )

    def test_false_value(self):

        self.assertEqual(
            stats.format_csv_value(False),
            "false"
        )

    def test_none_value(self):

        self.assertEqual(
            stats.format_csv_value(None),
            ""
        )

    def test_zero_value(self):

        result = stats.format_csv_value(0)

        self.assertEqual(result, 0)

        self.assertIs(type(result), int)

    def test_numeric_values_preserved(self):

        for value in (15, -5, 0.8, 100.0):

            with self.subTest(value=value):

                result = stats.format_csv_value(value)

                self.assertEqual(result, value)

                self.assertIs(
                    type(result),
                    type(value)
                )

    def test_string_values_preserved(self):

        values = (
            TARGET_RUN_ID,
            EVENT_1,
            "",
            "worker01.jsonl",
            "file,with,commas.jsonl",
            "Dữ liệu kiểm thử",
            'value with "quotes"'
        )

        for value in values:

            with self.subTest(value=value):

                self.assertEqual(
                    stats.format_csv_value(value),
                    value
                )

class TestJSONExport(unittest.TestCase):

    def setUp(self):

        self.temp_dir = TemporaryDirectory()

        self.addCleanup(self.temp_dir.cleanup)

        self.output_dir = Path(self.temp_dir.name)

        self.statistics = stats.MessageStatistics(
            TARGET_RUN_ID
        )

    def test_empty_statistics_json(self):

        output_file = stats.export_statistics_json(
            self.statistics,
            self.output_dir
        )

        self.assertEqual(
            output_file.name,
            "message_statistics.json"
        )

        self.assertTrue(output_file.is_file())

        data = json.loads(
            output_file.read_text(
                encoding="utf-8"
            )
        )

        self.assertEqual(len(data), 29)

        self.assertEqual(
            data,
            self.statistics.to_dict()
        )

        self.assertEqual(
            data["total_records"],
            0
        )

        self.assertIs(
            data["scan_complete"],
            False
        )

    def test_populated_statistics_round_trip(self):

        s = self.statistics

        s.in_scope_records = 3
        s.valid_records = 2
        s.in_scope_invalid_records = 1

        s.event_id_counts.update({
            EVENT_1: 2,
            EVENT_2: 1
        })

        s.valid_event_id_counts[EVENT_1] = 2

        s.invalid_event_id_counts[EVENT_2] = 1

        s.run_id_counts[TARGET_RUN_ID] = 3

        s.file_record_counts["worker01.jsonl"] = 3

        s.error_rule_counts["N01"] = 1

        s.scan_finished = True

        stats.validate_statistics_consistency(s)

        output_file = stats.export_statistics_json(
            s,
            self.output_dir
        )

        data = json.loads(
            output_file.read_text(
                encoding="utf-8"
            )
        )

        self.assertEqual(data, s.to_dict())

        self.assertEqual(
            data["total_records"],
            3
        )

        self.assertEqual(
            data["unique_event_ids"],
            2
        )

        self.assertEqual(
            data["invalid_records"],
            1
        )

        self.assertIs(
            data["scan_complete"],
            True
        )

    def test_unicode_json_export(self):

        filename = "dữ liệu kiểm thử.jsonl"

        s = self.statistics

        s.in_scope_records = 1
        s.valid_records = 1
        s.event_id_counts[EVENT_1] = 1
        s.valid_event_id_counts[EVENT_1] = 1
        s.run_id_counts[TARGET_RUN_ID] = 1
        s.file_record_counts[filename] = 1
        s.scan_finished = True

        stats.validate_statistics_consistency(s)

        output_file = stats.export_statistics_json(
            s,
            self.output_dir
        )

        content = output_file.read_text(
            encoding="utf-8"
        )

        self.assertIn(filename, content)

        data = json.loads(content)

        self.assertEqual(
            data["file_record_counts"][filename],
            1
        )

    def test_existing_json_not_overwritten(self):

        output_file = (
            self.output_dir
            / "message_statistics.json"
        )

        original_content = b"existing report"

        output_file.write_bytes(
            original_content
        )

        with self.assertRaises(FileExistsError):

            stats.export_statistics_json(
                self.statistics,
                self.output_dir
            )

        self.assertEqual(
            output_file.read_bytes(),
            original_content
        )


class TestCSVExports(unittest.TestCase):

    def setUp(self):
        self.temp_dir = TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        self.output_dir = Path(self.temp_dir.name)
        self.statistics = stats.MessageStatistics(TARGET_RUN_ID)

    def read_rows(self, path):
        with path.open("r", encoding="utf-8", newline="") as file:
            return list(csv.reader(file))

    def test_write_csv_header_only(self):
        path = self.output_dir / "empty.csv"

        result = stats.write_csv_report(
            path,
            ("metric", "value"),
            []
        )

        self.assertEqual(result, path)
        self.assertEqual(
            self.read_rows(path),
            [["metric", "value"]]
        )

    def test_write_csv_value_formatting(self):
        path = self.output_dir / "values.csv"

        stats.write_csv_report(
            path,
            ("a", "b", "c", "d"),
            [(True, False, None, 0)]
        )

        self.assertEqual(
            self.read_rows(path),
            [
                ["a", "b", "c", "d"],
                ["true", "false", "", "0"]
            ]
        )

    def test_write_csv_special_characters(self):
        path = self.output_dir / "special.csv"

        values = (
            "file,with,commas.jsonl",
            'value with "quotes"',
            "Dữ liệu kiểm thử",
            "line1\nline2"
        )

        stats.write_csv_report(
            path,
            ("a", "b", "c", "d"),
            [values]
        )

        self.assertEqual(
            self.read_rows(path)[1],
            list(values)
        )

    def test_write_csv_existing_file_rejected(self):
        path = self.output_dir / "existing.csv"
        original = b"existing report"

        path.write_bytes(original)

        with self.assertRaises(FileExistsError):
            stats.write_csv_report(
                path,
                ("metric", "value"),
                [("total", 10)]
            )

        self.assertEqual(path.read_bytes(), original)

    def test_summary_csv_scalar_fields(self):
        path = stats.export_summary_csv(
            self.statistics,
            self.output_dir
        )

        rows = self.read_rows(path)

        self.assertEqual(path.name, "message_statistics.csv")
        self.assertEqual(rows[0], ["metric", "value"])
        self.assertEqual(len(rows), 21)

        expected = {
            key: str(value).lower()
            if isinstance(value, bool)
            else str(value)
            for key, value in self.statistics.to_dict().items()
            if not isinstance(value, dict)
        }

        self.assertEqual(dict(rows[1:]), expected)

    def test_summary_csv_explicit_zero_counts(self):
        path = stats.export_summary_csv(
            self.statistics,
            self.output_dir
        )

        data = dict(self.read_rows(path)[1:])

        for key in (
            "total_records",
            "valid_records",
            "invalid_records",
            "excluded_records",
            "file_error_count",
            "unique_event_ids",
            "unique_run_ids"
        ):
            with self.subTest(metric=key):
                self.assertEqual(data[key], "0")

        self.assertEqual(data["scan_finished"], "false")
        self.assertEqual(data["scan_complete"], "false")

    def test_event_csv_counts_and_sorting(self):
        s = self.statistics

        s.event_id_counts.update({
            EVENT_3: 1,
            EVENT_1: 3,
            EVENT_2: 2
        })

        s.valid_event_id_counts.update({
            EVENT_1: 2,
            EVENT_2: 2
        })

        s.invalid_event_id_counts.update({
            EVENT_1: 1,
            EVENT_3: 1
        })

        path = stats.export_event_statistics_csv(
            s,
            self.output_dir
        )

        self.assertEqual(
            self.read_rows(path),
            [
                [
                    "event_id",
                    "total_count",
                    "valid_count",
                    "invalid_count"
                ],
                [EVENT_1, "3", "2", "1"],
                [EVENT_2, "2", "2", "0"],
                [EVENT_3, "1", "0", "1"]
            ]
        )

    def test_run_csv_counts_and_target_flag(self):
        s = self.statistics

        s.run_id_counts.update({
            OTHER_RUN_ID: 4,
            TARGET_RUN_ID: 6
        })

        s.excluded_run_id_counts[OTHER_RUN_ID] = 4

        path = stats.export_run_statistics_csv(
            s,
            self.output_dir
        )

        self.assertEqual(
            self.read_rows(path),
            [
                [
                    "run_id",
                    "total_count",
                    "excluded_count",
                    "is_target"
                ],
                [TARGET_RUN_ID, "6", "0", "true"],
                [OTHER_RUN_ID, "4", "4", "false"]
            ]
        )

    def test_file_csv_union_and_sorting(self):
        s = self.statistics

        s.file_record_counts.update({
            "worker03.jsonl": 5,
            "worker01.jsonl": 3
        })

        s.file_error_counts.update({
            "worker02.jsonl": 1,
            "worker01.jsonl": 2
        })

        path = stats.export_file_statistics_csv(
            s,
            self.output_dir
        )

        self.assertEqual(
            self.read_rows(path),
            [
                [
                    "source_file",
                    "record_count",
                    "file_error_count"
                ],
                ["worker01.jsonl", "3", "2"],
                ["worker02.jsonl", "0", "1"],
                ["worker03.jsonl", "5", "0"]
            ]
        )

    def test_error_csv_scope_and_sorting(self):
        s = self.statistics

        s.error_rule_counts.update({
            "N01": 3,
            "I01": 2
        })

        s.file_error_rule_counts.update({
            "F03": 2,
            "F01": 1
        })

        path = stats.export_error_statistics_csv(
            s,
            self.output_dir
        )

        self.assertEqual(
            self.read_rows(path),
            [
                [
                    "error_scope",
                    "rule_id",
                    "occurrence_count"
                ],
                ["RECORD", "I01", "2"],
                ["RECORD", "N01", "3"],
                ["FILE", "F01", "1"],
                ["FILE", "F03", "2"]
            ]
        )

    def test_empty_detail_csv_headers(self):
        cases = (
            (
                stats.export_event_statistics_csv,
                "event_id_statistics.csv",
                [
                    "event_id",
                    "total_count",
                    "valid_count",
                    "invalid_count"
                ]
            ),
            (
                stats.export_run_statistics_csv,
                "run_id_statistics.csv",
                [
                    "run_id",
                    "total_count",
                    "excluded_count",
                    "is_target"
                ]
            ),
            (
                stats.export_file_statistics_csv,
                "file_statistics.csv",
                [
                    "source_file",
                    "record_count",
                    "file_error_count"
                ]
            ),
            (
                stats.export_error_statistics_csv,
                "error_rule_statistics.csv",
                [
                    "error_scope",
                    "rule_id",
                    "occurrence_count"
                ]
            )
        )

        for exporter, filename, header in cases:
            with self.subTest(filename=filename):
                path = exporter(
                    self.statistics,
                    self.output_dir
                )

                self.assertEqual(path.name, filename)
                self.assertEqual(
                    self.read_rows(path),
                    [header]
                )

    def test_all_csv_exports_reject_overwrite(self):
        exporters = (
            stats.export_summary_csv,
            stats.export_event_statistics_csv,
            stats.export_run_statistics_csv,
            stats.export_file_statistics_csv,
            stats.export_error_statistics_csv
        )

        for exporter in exporters:
            with self.subTest(exporter=exporter.__name__):
                path = exporter(
                    self.statistics,
                    self.output_dir
                )

                before = path.read_bytes()

                with self.assertRaises(FileExistsError):
                    exporter(
                        self.statistics,
                        self.output_dir
                    )

                self.assertEqual(path.read_bytes(), before)

class TestOutputDirectoryValidation(unittest.TestCase):

    def setUp(self):
        self.temp_dir = TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        self.root = Path(self.temp_dir.name)
        self.storage_dir = self.root / "storage"
        self.storage_dir.mkdir()

    def assert_protected(self, output_dir):
        with self.assertRaisesRegex(
            ValueError,
            "protected storage"
        ):
            stats.validate_output_directory(
                self.storage_dir,
                output_dir
            )

    def test_new_output_directory_allowed(self):
        output_dir = self.root / "reports"

        result = stats.validate_output_directory(
            self.storage_dir,
            output_dir
        )

        self.assertEqual(result, output_dir.resolve())
        self.assertFalse(output_dir.exists())

    def test_source_directory_rejected(self):
        self.assert_protected(self.storage_dir)

    def test_source_child_directory_rejected(self):
        output_dir = self.storage_dir / "reports"

        self.assert_protected(output_dir)
        self.assertFalse(output_dir.exists())

    def test_normalized_source_path_rejected(self):
        output_dir = (
            self.storage_dir
            / ".."
            / "storage"
            / "reports"
        )

        self.assert_protected(output_dir)

        self.assertFalse(
            (self.storage_dir / "reports").exists()
        )

    def test_main_storage_protected(self):
        output_dir = (
            PROJECT_ROOT
            / "experiments"
            / "scaling_results"
            / "docker_storage"
            / "unit_test_report"
        )

        self.assert_protected(output_dir)

    def test_offset_storage_protected(self):
        output_dir = (
            PROJECT_ROOT
            / "experiments"
            / "offset_results"
            / "storage"
            / "unit_test_report"
        )

        self.assert_protected(output_dir)

    def test_kafka_data_protected(self):
        output_dir = (
            PROJECT_ROOT
            / "kafka"
            / "kafka-data"
            / "unit_test_report"
        )

        self.assert_protected(output_dir)

    def test_existing_directory_rejected(self):
        output_dir = self.root / "reports"
        output_dir.mkdir()

        existing_file = output_dir / "report.csv"
        existing_file.write_bytes(b"existing report")

        with self.assertRaises(FileExistsError):
            stats.validate_output_directory(
                self.storage_dir,
                output_dir
            )

        self.assertEqual(
            existing_file.read_bytes(),
            b"existing report"
        )

    def test_existing_file_rejected(self):
        output_dir = self.root / "reports"
        output_dir.write_bytes(b"existing file")

        with self.assertRaises(FileExistsError):
            stats.validate_output_directory(
                self.storage_dir,
                output_dir
            )

        self.assertEqual(
            output_dir.read_bytes(),
            b"existing file"
        )

    def test_nested_output_validation_is_read_only(self):
        output_dir = (
            self.root
            / "new_parent"
            / "nested"
            / "reports"
        )

        result = stats.validate_output_directory(
            self.storage_dir,
            output_dir
        )

        self.assertEqual(result, output_dir.resolve())

        self.assertFalse(
            (self.root / "new_parent").exists()
        )

        self.assertEqual(
            list(self.storage_dir.iterdir()),
            []
        )


class TestExportAllStatistics(unittest.TestCase):

    def setUp(self):
        self.temp_dir = TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        self.root = Path(self.temp_dir.name)
        self.storage_dir = self.root / "storage"
        self.storage_dir.mkdir()

        self.output_dir = self.root / "reports"

        self.statistics = stats.MessageStatistics(
            TARGET_RUN_ID
        )

        self.statistics.scan_finished = True

    def test_export_all_six_reports(self):
        files = stats.export_all_statistics(
            self.statistics,
            self.storage_dir,
            self.output_dir
        )

        self.assertIsInstance(files, tuple)
        self.assertEqual(len(files), 6)

        self.assertEqual(
            {path.name for path in files},
            REPORT_NAMES
        )

        self.assertTrue(
            all(path.is_file() for path in files)
        )

    def test_export_report_order(self):
        files = stats.export_all_statistics(
            self.statistics,
            self.storage_dir,
            self.output_dir
        )

        self.assertEqual(
            [path.name for path in files],
            [
                "message_statistics.json",
                "message_statistics.csv",
                "event_id_statistics.csv",
                "run_id_statistics.csv",
                "file_statistics.csv",
                "error_rule_statistics.csv"
            ]
        )

    def test_unfinished_statistics_rejected(self):
        self.statistics.scan_finished = False

        with self.assertRaises(ValueError):
            stats.export_all_statistics(
                self.statistics,
                self.storage_dir,
                self.output_dir
            )

        self.assertFalse(self.output_dir.exists())

    def test_inconsistent_statistics_rejected(self):
        self.statistics.valid_records = 1

        with self.assertRaises(ValueError):
            stats.export_all_statistics(
                self.statistics,
                self.storage_dir,
                self.output_dir
            )

        self.assertFalse(self.output_dir.exists())

    def test_incomplete_statistics_exported(self):
        s = self.statistics

        s.file_error_count = 1
        s.file_error_rule_counts["F01"] = 1

        files = stats.export_all_statistics(
            s,
            self.storage_dir,
            self.output_dir
        )

        self.assertEqual(len(files), 6)

        data = json.loads(
            (
                self.output_dir
                / "message_statistics.json"
            ).read_text(encoding="utf-8")
        )

        self.assertIs(data["scan_finished"], True)
        self.assertIs(data["scan_complete"], False)
        self.assertEqual(data["file_error_count"], 1)

    def test_existing_output_preserved(self):
        self.output_dir.mkdir()

        existing_file = (
            self.output_dir / "existing.csv"
        )

        existing_file.write_bytes(b"original report")

        with self.assertRaises(FileExistsError):
            stats.export_all_statistics(
                self.statistics,
                self.storage_dir,
                self.output_dir
            )

        self.assertEqual(
            existing_file.read_bytes(),
            b"original report"
        )

        self.assertEqual(
            list(self.output_dir.iterdir()),
            [existing_file]
        )

    def test_export_failure_rolls_back(self):
        def failing_export(statistics, output_dir):
            output_dir = Path(output_dir)

            self.assertTrue(
                (
                    output_dir
                    / "message_statistics.json"
                ).is_file()
            )

            partial_file = (
                output_dir
                / "message_statistics.csv"
            )

            partial_file.write_bytes(b"partial data")

            raise OSError("Simulated export failure")

        with patch.object(
            stats,
            "export_summary_csv",
            side_effect=failing_export
        ) as mocked_export:

            with self.assertRaisesRegex(
                OSError,
                "Simulated export failure"
            ):
                stats.export_all_statistics(
                    self.statistics,
                    self.storage_dir,
                    self.output_dir
                )

        mocked_export.assert_called_once()

        self.assertFalse(self.output_dir.exists())

    def test_source_preserved_on_export_failure(self):
        source_file = (
            self.storage_dir / "worker01.jsonl"
        )

        original = b'{"event_id":"TEST-000001"}\n'

        source_file.write_bytes(original)

        with patch.object(
            stats,
            "export_file_statistics_csv",
            side_effect=OSError("Simulated failure")
        ):
            with self.assertRaises(OSError):
                stats.export_all_statistics(
                    self.statistics,
                    self.storage_dir,
                    self.output_dir
                )

        self.assertEqual(
            source_file.read_bytes(),
            original
        )

        self.assertEqual(
            list(self.storage_dir.iterdir()),
            [source_file]
        )

        self.assertFalse(self.output_dir.exists())

class TestConsoleOutput(unittest.TestCase):

    def capture_summary(self, statistics):
        stdout = io.StringIO()

        with redirect_stdout(stdout):
            stats.print_statistics_summary(statistics)

        return stdout.getvalue()

    def test_complete_summary(self):
        s = stats.MessageStatistics(TARGET_RUN_ID)
        s.scan_finished = True

        output = self.capture_summary(s)

        self.assertIn(
            "EEWS - STORAGE MESSAGE STATISTICS",
            output
        )

        self.assertIn(TARGET_RUN_ID, output)

        self.assertIn(
            "Scan status: COMPLETE",
            output
        )

        self.assertNotIn(
            "Scan status: INCOMPLETE",
            output
        )

    def test_incomplete_summary_warning(self):
        s = stats.MessageStatistics(TARGET_RUN_ID)

        s.scan_finished = True
        s.file_error_count = 1
        s.file_error_rule_counts["F01"] = 1

        output = self.capture_summary(s)

        self.assertIn(
            "Scan status: INCOMPLETE",
            output
        )

        self.assertIn(
            "WARNING: Statistics may contain partial results",
            output
        )

    def test_summary_displays_metrics(self):
        s = stats.MessageStatistics(TARGET_RUN_ID)
        s.scan_finished = True

        output = self.capture_summary(s)

        expected_labels = (
            "Target Run ID",
            "Total records",
            "In-scope records",
            "Valid records",
            "Invalid records",
            "Excluded records",
            "Unresolved records",
            "Unique Event IDs",
            "Records with Event ID",
            "Records without Event ID",
            "Unique Run IDs",
            "Records without Run ID",
            "Records with warnings",
            "Warning count",
            "Files with records",
            "File errors",
            "Scan finished",
            "Scan complete"
        )

        actual_labels = {
            line.split(":", 1)[0].strip()
            for line in output.splitlines()
            if ":" in line
        }

        self.assertTrue(
            set(expected_labels).issubset(actual_labels)
        )

    def test_exported_report_summary(self):
        output_dir = Path("reports")

        files = tuple(
            output_dir / name
            for name in sorted(REPORT_NAMES)
        )

        stdout = io.StringIO()

        with redirect_stdout(stdout):
            stats.print_exported_reports(files)

        output = stdout.getvalue()

        self.assertIn("EXPORTED REPORTS", output)

        for filename in REPORT_NAMES:
            with self.subTest(filename=filename):
                self.assertIn(filename, output)

        self.assertIn(
            "Total exported reports: 6",
            output
        )

        self.assertIn(
            "Output directory:",
            output
        )

        self.assertIn(
            "Export status: SUCCESS",
            output
        )

class TestStatisticsMain(unittest.TestCase):

    def setUp(self):
        self.temp_dir = TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        self.root = Path(self.temp_dir.name)

        self.storage_dir = self.root / "storage"
        self.storage_dir.mkdir()

        self.output_dir = self.root / "reports"

    def build_args(
        self,
        storage_dir=None,
        output_dir=None,
        run_id=TARGET_RUN_ID
    ):
        if storage_dir is None:
            storage_dir = self.storage_dir

        if output_dir is None:
            output_dir = self.output_dir

        return [
            "--storage-dir",
            str(storage_dir),
            "--run-id",
            run_id,
            "--output-dir",
            str(output_dir)
        ]

    def run_main(self, arguments):
        stdout = io.StringIO()
        stderr = io.StringIO()

        with redirect_stdout(stdout):
            with redirect_stderr(stderr):
                exit_code = stats.main(arguments)

        return (
            exit_code,
            stdout.getvalue(),
            stderr.getvalue()
        )

    def test_main_success_exit_zero(self):
        code, stdout, stderr = self.run_main(
            self.build_args()
        )

        self.assertEqual(code, 0)
        self.assertEqual(stderr, "")

        self.assertIn(
            "Scan status: COMPLETE",
            stdout
        )

        self.assertIn(
            "Export status: SUCCESS",
            stdout
        )

        self.assertEqual(
            {p.name for p in self.output_dir.iterdir()},
            REPORT_NAMES
        )

    def test_main_incomplete_scan_exit_three(self):
        missing_storage = (
            self.root / "missing_storage"
        )

        code, stdout, stderr = self.run_main(
            self.build_args(
                storage_dir=missing_storage
            )
        )

        self.assertEqual(code, 3)
        self.assertEqual(stderr, "")

        self.assertIn(
            "Scan status: INCOMPLETE",
            stdout
        )

        self.assertIn(
            "Export status: SUCCESS",
            stdout
        )

        self.assertEqual(
            {p.name for p in self.output_dir.iterdir()},
            REPORT_NAMES
        )

    def test_main_existing_output_exit_one(self):
        self.output_dir.mkdir()

        existing_file = (
            self.output_dir / "existing.csv"
        )

        existing_file.write_bytes(b"original")

        with patch.object(
            stats,
            "collect_storage_statistics"
        ) as mocked_collect:

            code, stdout, stderr = self.run_main(
                self.build_args()
            )

        self.assertEqual(code, 1)

        self.assertIn("FileExistsError", stderr)

        self.assertNotIn(
            "Export status: SUCCESS",
            stdout
        )

        mocked_collect.assert_not_called()

        self.assertEqual(
            existing_file.read_bytes(),
            b"original"
        )

    def test_main_protected_output_exit_one(self):
        protected_output = (
            self.storage_dir / "reports"
        )

        with patch.object(
            stats,
            "collect_storage_statistics"
        ) as mocked_collect:

            code, stdout, stderr = self.run_main(
                self.build_args(
                    output_dir=protected_output
                )
            )

        self.assertEqual(code, 1)
        self.assertIn("ValueError", stderr)
        self.assertIn("protected storage", stderr)

        mocked_collect.assert_not_called()

        self.assertFalse(protected_output.exists())

    def test_main_missing_arguments_exit_two(self):
        stderr = io.StringIO()

        with redirect_stderr(stderr):
            with self.assertRaises(SystemExit) as ctx:
                stats.main([])

        self.assertEqual(ctx.exception.code, 2)
        self.assertFalse(self.output_dir.exists())

    def test_main_invalid_run_id_exit_two(self):
        stderr = io.StringIO()

        with redirect_stderr(stderr):
            with self.assertRaises(SystemExit) as ctx:
                stats.main(
                    self.build_args(run_id="INVALID")
                )

        self.assertEqual(ctx.exception.code, 2)
        self.assertFalse(self.output_dir.exists())

    def test_main_collection_failure_exit_one(self):
        with patch.object(
            stats,
            "collect_storage_statistics",
            side_effect=OSError(
                "Simulated collection failure"
            )
        ) as mocked_collect:

            code, stdout, stderr = self.run_main(
                self.build_args()
            )

        mocked_collect.assert_called_once()

        self.assertEqual(code, 1)

        self.assertIn(
            "Simulated collection failure",
            stderr
        )

        self.assertNotIn(
            "Export status: SUCCESS",
            stdout
        )

        self.assertFalse(self.output_dir.exists())

    def test_main_export_failure_exit_one(self):
        with patch.object(
            stats,
            "export_summary_csv",
            side_effect=OSError(
                "Simulated export failure"
            )
        ) as mocked_export:

            code, stdout, stderr = self.run_main(
                self.build_args()
            )

        mocked_export.assert_called_once()

        self.assertEqual(code, 1)

        self.assertIn(
            "Simulated export failure",
            stderr
        )

        self.assertNotIn(
            "Export status: SUCCESS",
            stdout
        )

        self.assertFalse(self.output_dir.exists())


if __name__ == "__main__":

    unittest.main()
