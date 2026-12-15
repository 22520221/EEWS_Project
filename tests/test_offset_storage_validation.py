import json
import unittest

from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from types import GeneratorType
from unittest.mock import patch

from experiments import validate_offset_storage as validator


# ==========================================
# TEST CONSTANTS
# ==========================================

TARGET_RUN_ID = "A7F29C10"
OTHER_RUN_ID = "B8E39D20"


# ==========================================
# TEST DATA FACTORIES
# ==========================================

def make_archive_record(
    run_id=TARGET_RUN_ID,
    sequence=1,
    waveform_mode=True,
    **overrides
):

    record = {
        "schema_version": "1.0",
        "event_type": "archive.event",
        "event_id": f"{run_id}-{sequence:06d}",
        "run_id": run_id,
        "sequence": sequence,
        "station_id": "STA001",
        "timestamp": "2026-12-12T10:00:00Z",
        "latitude": 10.772,
        "longitude": 106.698,
        "amplitude": 0.8,
        "sampling_rate": 100,
        "channel": "HHZ",
        "data_source": "simulation",
        "archived_at": "2026-12-12T10:00:01+00:00"
    }

    if waveform_mode:

        record.update({
            "waveform": [
                0.1,
                0.8,
                -0.2,
                0.3
            ],
            "sample_count": 4,
            "window_seconds": 0.04,
            "signal_type": "p_wave"
        })

    record.update(overrides)

    return record


def encode_record(record):

    return (
        json.dumps(
            record,
            ensure_ascii=False,
            allow_nan=False
        ).encode("utf-8")
        + b"\n"
    )


def make_source_line(
    record,
    source_file="test.jsonl",
    line_number=1
):

    return validator.SourceLine(
        source_file=source_file,
        line_number=line_number,
        raw_bytes=encode_record(record)
    )


def get_rule_ids(errors):

    return {
        error.rule_id
        for error in errors
    }


# ==========================================
# TEST FIXTURE
# ==========================================

class StorageTestCase(unittest.TestCase):

    def setUp(self):

        self.temp_dir = TemporaryDirectory()

        self.addCleanup(
            self.temp_dir.cleanup
        )

        self.storage_dir = Path(
            self.temp_dir.name
        )

    def write_file(
        self,
        relative_path,
        content
    ):

        file_path = (
            self.storage_dir
            / relative_path
        )

        file_path.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        file_path.write_bytes(content)

        return file_path


# ==========================================
# TEST DATA FACTORIES
# ==========================================

class TestFixtures(unittest.TestCase):

    def test_waveform_fixture(self):

        record = make_archive_record()

        self.assertEqual(
            len(record),
            18
        )

        self.assertEqual(
            record["sample_count"],
            len(record["waveform"])
        )

        self.assertFalse(
            validator.validate_archive_schema(
                record
            )
        )

        self.assertFalse(
            validator.validate_record_identity(
                record
            )
        )

        self.assertFalse(
            validator.validate_signal_content(
                record
            )
        )

    def test_amplitude_fixture(self):

        record = make_archive_record(
            waveform_mode=False
        )

        self.assertEqual(
            len(record),
            14
        )

        self.assertNotIn(
            "waveform",
            record
        )

        self.assertFalse(
            validator.validate_archive_schema(
                record
            )
        )

        self.assertFalse(
            validator.validate_signal_content(
                record
            )
        )

    def test_independent_fixtures(self):

        first = make_archive_record()

        second = make_archive_record()

        first["waveform"][0] = 999

        self.assertEqual(
            second["waveform"][0],
            0.1
        )

    def test_fixture_overrides(self):

        record = make_archive_record(
            sequence=2,
            amplitude=-1
        )

        self.assertEqual(
            record["event_id"],
            "A7F29C10-000002"
        )

        self.assertEqual(
            record["amplitude"],
            -1
        )

    def test_source_line_fixture(self):

        record = make_archive_record()

        source = make_source_line(
            record,
            source_file="worker01.jsonl",
            line_number=5
        )

        self.assertEqual(
            source.source_file,
            "worker01.jsonl"
        )

        self.assertEqual(
            source.line_number,
            5
        )

        self.assertEqual(
            json.loads(source.raw_bytes),
            record
        )

    def test_temporary_storage_fixture(self):

        with TemporaryDirectory() as directory:

            root = Path(directory)

            file_path = root / "test.jsonl"

            file_path.write_bytes(
                encode_record(
                    make_archive_record()
                )
            )

            self.assertTrue(
                file_path.is_file()
            )

        self.assertFalse(
            root.exists()
        )

# ==========================================
# FILE DISCOVERY TESTS
# ==========================================

class TestFileDiscovery(StorageTestCase):

    def test_empty_storage(self):

        files = validator.discover_jsonl_files(
            self.storage_dir
        )

        self.assertEqual(files, [])

    def test_missing_storage_directory(self):

        missing = self.storage_dir / "missing"

        with self.assertRaises(FileNotFoundError):

            validator.discover_jsonl_files(
                missing
            )

        self.assertFalse(missing.exists())

    def test_storage_path_is_file(self):

        file_path = self.write_file(
            "storage.txt",
            b"test"
        )

        with self.assertRaises(NotADirectoryError):

            validator.discover_jsonl_files(
                file_path
            )

    def test_only_jsonl_files(self):

        self.write_file("a.jsonl", b"{}\n")
        self.write_file("b.txt", b"test")
        self.write_file("c.json", b"{}")
        self.write_file("d.csv", b"id,value")

        files = validator.discover_jsonl_files(
            self.storage_dir
        )

        self.assertEqual(
            [p.name for p in files],
            ["a.jsonl"]
        )

    def test_case_insensitive_extension(self):

        self.write_file("a.jsonl", b"{}\n")
        self.write_file("b.JSONL", b"{}\n")
        self.write_file("c.Jsonl", b"{}\n")

        files = validator.discover_jsonl_files(
            self.storage_dir
        )

        self.assertEqual(
            [p.name for p in files],
            [
                "a.jsonl",
                "b.JSONL",
                "c.Jsonl"
            ]
        )

    def test_recursive_discovery(self):

        self.write_file(
            "worker02/b.jsonl",
            b"{}\n"
        )

        self.write_file(
            "worker01/a.jsonl",
            b"{}\n"
        )

        self.write_file(
            "worker01/nested/c.jsonl",
            b"{}\n"
        )

        files = validator.discover_jsonl_files(
            self.storage_dir
        )

        root = self.storage_dir.resolve()

        relative_paths = [
            p.relative_to(root).as_posix()
            for p in files
        ]

        self.assertEqual(
            relative_paths,
            [
                "worker01/a.jsonl",
                "worker01/nested/c.jsonl",
                "worker02/b.jsonl"
            ]
        )

    def test_ignore_jsonl_directory(self):

        fake_file = (
            self.storage_dir
            / "fake.jsonl"
        )

        fake_file.mkdir()

        self.write_file(
            "real.jsonl",
            b"{}\n"
        )

        files = validator.discover_jsonl_files(
            self.storage_dir
        )

        self.assertEqual(
            [p.name for p in files],
            ["real.jsonl"]
        )

    def test_deterministic_discovery_order(self):

        self.write_file("z.jsonl", b"{}\n")
        self.write_file("c.jsonl", b"{}\n")
        self.write_file("a.jsonl", b"{}\n")
        self.write_file("b.jsonl", b"{}\n")

        expected = [
            "a.jsonl",
            "b.jsonl",
            "c.jsonl",
            "z.jsonl"
        ]

        for attempt in range(5):

            with self.subTest(attempt=attempt):

                files = (
                    validator.discover_jsonl_files(
                        self.storage_dir
                    )
                )

                self.assertEqual(
                    [p.name for p in files],
                    expected
                )

# ==========================================
# JSONL READER TESTS
# ==========================================

class TestJSONLReader(StorageTestCase):

    def test_empty_jsonl_file(self):

        file_path = self.write_file(
            "empty.jsonl",
            b""
        )

        rows = list(
            validator.iter_jsonl_file(
                file_path,
                self.storage_dir
            )
        )

        self.assertEqual(rows, [])

    def test_single_line(self):

        file_path = self.write_file(
            "single.jsonl",
            b"{}\n"
        )

        rows = list(
            validator.iter_jsonl_file(
                file_path,
                self.storage_dir
            )
        )

        self.assertEqual(len(rows), 1)

        self.assertEqual(
            rows[0].source_file,
            "single.jsonl"
        )

        self.assertEqual(
            rows[0].line_number,
            1
        )

        self.assertEqual(
            rows[0].raw_bytes,
            b"{}\n"
        )

    def test_multiple_lines(self):

        file_path = self.write_file(
            "multiple.jsonl",
            b"a\nb\nc\n"
        )

        rows = list(
            validator.iter_jsonl_file(
                file_path,
                self.storage_dir
            )
        )

        self.assertEqual(
            [r.line_number for r in rows],
            [1, 2, 3]
        )

        self.assertEqual(
            [r.raw_bytes for r in rows],
            [
                b"a\n",
                b"b\n",
                b"c\n"
            ]
        )

    def test_final_line_without_newline(self):

        file_path = self.write_file(
            "no_newline.jsonl",
            b"{}\n{}"
        )

        rows = list(
            validator.iter_jsonl_file(
                file_path,
                self.storage_dir
            )
        )

        self.assertEqual(len(rows), 2)

        self.assertEqual(
            rows[1].raw_bytes,
            b"{}"
        )

        self.assertEqual(
            rows[1].line_number,
            2
        )

    def test_blank_lines_preserved(self):

        file_path = self.write_file(
            "blank.jsonl",
            b"{}\n\n   \n{}\n"
        )

        rows = list(
            validator.iter_jsonl_file(
                file_path,
                self.storage_dir
            )
        )

        self.assertEqual(len(rows), 4)

        self.assertEqual(
            rows[1].raw_bytes,
            b"\n"
        )

        self.assertEqual(
            rows[2].raw_bytes,
            b"   \n"
        )

    def test_invalid_utf8_preserved(self):

        file_path = self.write_file(
            "invalid_utf8.jsonl",
            b"{}\n\xff\xfe\n{}\n"
        )

        rows = list(
            validator.iter_jsonl_file(
                file_path,
                self.storage_dir
            )
        )

        self.assertEqual(len(rows), 3)

        self.assertEqual(
            rows[1].raw_bytes,
            b"\xff\xfe\n"
        )

        self.assertEqual(
            rows[1].line_number,
            2
        )

    def test_lf_and_crlf_preserved(self):

        file_path = self.write_file(
            "line_endings.jsonl",
            b"a\nb\r\nc\n"
        )

        rows = list(
            validator.iter_jsonl_file(
                file_path,
                self.storage_dir
            )
        )

        self.assertEqual(
            [r.raw_bytes for r in rows],
            [
                b"a\n",
                b"b\r\n",
                b"c\n"
            ]
        )

    def test_relative_source_path(self):

        file_path = self.write_file(
            "worker01/nested/data.jsonl",
            b"{}\n"
        )

        rows = list(
            validator.iter_jsonl_file(
                file_path,
                self.storage_dir
            )
        )

        self.assertEqual(
            rows[0].source_file,
            "worker01/nested/data.jsonl"
        )

    def test_multiple_files_line_numbers(self):

        self.write_file(
            "b.jsonl",
            b"b1\nb2\n"
        )

        self.write_file(
            "a.jsonl",
            b"a1\na2\na3\n"
        )

        rows = list(
            validator.iter_storage_lines(
                self.storage_dir
            )
        )

        actual = [
            (
                r.source_file,
                r.line_number,
                r.raw_bytes
            )
            for r in rows
        ]

        expected = [
            ("a.jsonl", 1, b"a1\n"),
            ("a.jsonl", 2, b"a2\n"),
            ("a.jsonl", 3, b"a3\n"),
            ("b.jsonl", 1, b"b1\n"),
            ("b.jsonl", 2, b"b2\n")
        ]

        self.assertEqual(
            actual,
            expected
        )

    def test_generator_interface(self):

        self.write_file(
            "data.jsonl",
            b"{}\n{}\n"
        )

        reader = validator.iter_storage_lines(
            self.storage_dir
        )

        self.addCleanup(reader.close)

        self.assertIsInstance(
            reader,
            GeneratorType
        )

        first = next(reader)

        self.assertEqual(
            first.line_number,
            1
        )

        second = next(reader)

        self.assertEqual(
            second.line_number,
            2
        )

        with self.assertRaises(StopIteration):

            next(reader)

    def test_reject_file_outside_storage(self):

        with TemporaryDirectory() as directory:

            outside_file = (
                Path(directory)
                / "outside.jsonl"
            )

            outside_file.write_bytes(
                b"{}\n"
            )

            with self.assertRaises(ValueError):

                list(
                    validator.iter_jsonl_file(
                        outside_file,
                        self.storage_dir
                    )
                )

    def test_large_file_line_and_byte_count(self):

        line_count = 100000

        content = b"{}\n" * line_count

        file_path = self.write_file(
            "large.jsonl",
            content
        )

        result = validator.count_storage_lines(
            self.storage_dir
        )

        self.assertEqual(
            result["total_lines"],
            line_count
        )

        self.assertEqual(
            result["total_bytes"],
            len(content)
        )

        self.assertEqual(
            file_path.read_bytes(),
            content
        )

    # ==========================================
# JSON PARSER TESTS
# ==========================================

class TestJSONParser(unittest.TestCase):

    def parse(self, raw_bytes, line_number=1):
        source = validator.SourceLine(
            source_file="parser_test.jsonl",
            line_number=line_number,
            raw_bytes=raw_bytes
        )

        return validator.parse_jsonl_line(source)

    def assert_parse_error(self, raw_bytes, rule_id):
        result = self.parse(raw_bytes)

        self.assertFalse(result.is_valid)
        self.assertIsNone(result.record)

        self.assertEqual(
            [e.rule_id for e in result.errors],
            [rule_id]
        )

    def test_valid_empty_object(self):
        result = self.parse(b"{}")

        self.assertTrue(result.is_valid)
        self.assertEqual(result.record, {})
        self.assertEqual(result.errors, ())

    def test_valid_nested_object(self):
        raw = (
            b'{"event_id":"TEST-000001",'
            b'"metadata":{"station":"STA001"},'
            b'"waveform":[0.1,0.8,-0.2]}'
        )

        result = self.parse(raw)

        self.assertTrue(result.is_valid)

        self.assertEqual(
            result.record["metadata"]["station"],
            "STA001"
        )

        self.assertEqual(
            result.record["waveform"],
            [0.1, 0.8, -0.2]
        )

    def test_valid_utf8_unicode(self):
        raw = '{"station_name":"Tram do dia chan \u0110\u1ed3ng Nai"}'

        result = self.parse(
            raw.encode("utf-8")
        )

        self.assertTrue(result.is_valid)

        self.assertEqual(
            result.record["station_name"],
            "Tram do dia chan \u0110\u1ed3ng Nai"
        )

    def test_invalid_utf8(self):
        cases = [
            b"\xff",
            b"\xff\xfe",
            b'{"name":"\xff"}'
        ]

        for raw in cases:
            with self.subTest(raw=raw):
                self.assert_parse_error(
                    raw,
                    "J01"
                )

    def test_blank_lines(self):
        cases = [
            b"",
            b"\n",
            b"   \r\n",
            b"\t"
        ]

        for raw in cases:
            with self.subTest(raw=raw):
                self.assert_parse_error(
                    raw,
                    "J02"
                )

    def test_malformed_json(self):
        cases = [
            b"{",
            b"{}{}",
            b"{invalid}",
            b"{,}",
            b'{"x":1,}'
        ]

        for raw in cases:
            with self.subTest(raw=raw):
                self.assert_parse_error(
                    raw,
                    "J03"
                )

    def test_non_object_json(self):
        cases = [
            b"[]",
            b"null",
            b"true",
            b"false",
            b"123",
            b'"text"'
        ]

        for raw in cases:
            with self.subTest(raw=raw):
                self.assert_parse_error(
                    raw,
                    "J04"
                )

    def test_non_finite_constants(self):
        cases = [
            b"NaN",
            b"Infinity",
            b"-Infinity",
            b'{"amplitude":NaN}',
            b'{"waveform":[Infinity]}'
        ]

        for raw in cases:
            with self.subTest(raw=raw):
                self.assert_parse_error(
                    raw,
                    "J05"
                )

    def test_float_overflow(self):
        cases = [
            b"1e999",
            b"-1e999",
            b'{"amplitude":1e999}',
            b'{"waveform":[-1e999]}'
        ]

        for raw in cases:
            with self.subTest(raw=raw):
                self.assert_parse_error(
                    raw,
                    "J05"
                )

    def test_duplicate_object_keys(self):
        cases = [
            b'{"event_id":"A","event_id":"B"}',
            b'{"x":1,"x":1}'
        ]

        for raw in cases:
            with self.subTest(raw=raw):
                self.assert_parse_error(
                    raw,
                    "J06"
                )

    def test_duplicate_nested_keys(self):
        raw = b'{"metadata":{"x":1,"x":2}}'

        self.assert_parse_error(
            raw,
            "J06"
        )

    def test_source_information_preserved(self):
        cases = [
            b"{}",
            b"{",
            b"\xff",
            b"\n"
        ]

        for raw in cases:
            with self.subTest(raw=raw):
                result = self.parse(
                    raw,
                    line_number=17
                )

                self.assertEqual(
                    result.source_file,
                    "parser_test.jsonl"
                )

                self.assertEqual(
                    result.line_number,
                    17
                )

    # ==========================================
# ARCHIVE SCHEMA TESTS
# ==========================================

class TestArchiveSchema(unittest.TestCase):

    def make_record(self, waveform=True):
        record = {
            "schema_version": "1.0",
            "event_type": "archive.event",
            "event_id": "A7F29C10-000001",
            "run_id": "A7F29C10",
            "sequence": 1,
            "station_id": "STA001",
            "timestamp": "2026-12-14T01:00:00Z",
            "latitude": 10.772,
            "longitude": 106.698,
            "amplitude": 0.8,
            "sampling_rate": 100,
            "channel": "HHZ",
            "data_source": "simulation",
            "archived_at": "2026-12-14T01:00:01+00:00"
        }

        if waveform:
            record.update({
                "waveform": [0.1, 0.8, -0.2, 0.3],
                "sample_count": 4,
                "window_seconds": 0.04,
                "signal_type": "p_wave"
            })

        return record

    def assert_schema_error(self, record, rule_id):
        errors = validator.validate_archive_schema(
            record
        )

        codes = {
            error.rule_id
            for error in errors
        }

        self.assertIn(rule_id, codes)

    def test_valid_amplitude_schema(self):
        record = self.make_record(
            waveform=False
        )

        self.assertEqual(len(record), 14)

        self.assertEqual(
            validator.validate_archive_schema(record),
            ()
        )

    def test_valid_waveform_schema(self):
        record = self.make_record()

        self.assertEqual(len(record), 18)

        self.assertEqual(
            validator.validate_archive_schema(record),
            ()
        )

    def test_invalid_schema_version(self):
        cases = [
            "2.0",
            "1",
            1.0,
            None,
            True,
            ""
        ]

        for value in cases:
            with self.subTest(value=value):
                record = self.make_record()
                record["schema_version"] = value

                self.assert_schema_error(
                    record,
                    "S01"
                )

    def test_invalid_event_type(self):
        cases = [
            "seismic.raw",
            "p_wave.result",
            "archive.confirmation",
            None,
            True,
            ""
        ]

        for value in cases:
            with self.subTest(value=value):
                record = self.make_record()
                record["event_type"] = value

                self.assert_schema_error(
                    record,
                    "S02"
                )

    def test_missing_base_fields(self):
        expected_fields = (
            "schema_version",
            "event_type",
            "event_id",
            "run_id",
            "sequence",
            "station_id",
            "timestamp",
            "latitude",
            "longitude",
            "amplitude",
            "sampling_rate",
            "channel",
            "data_source",
            "archived_at"
        )

        self.assertEqual(
            set(validator.BASE_FIELDS),
            set(expected_fields)
        )

        for field in expected_fields:
            with self.subTest(field=field):
                record = self.make_record()
                del record[field]

                self.assert_schema_error(
                    record,
                    "S03"
                )

    def test_invalid_station_id(self):
        cases = [
            "",
            "   ",
            None,
            123,
            True,
            []
        ]

        for value in cases:
            with self.subTest(value=value):
                record = self.make_record()
                record["station_id"] = value

                self.assert_schema_error(
                    record,
                    "S04"
                )

    def test_invalid_event_timestamp(self):
        cases = [
            "invalid",
            "2026-12-14",
            "2026-12-14T01:00:00",
            "",
            None,
            123,
            True
        ]

        for value in cases:
            with self.subTest(value=value):
                record = self.make_record()
                record["timestamp"] = value

                self.assert_schema_error(
                    record,
                    "S05"
                )

    def test_invalid_archive_timestamp(self):
        cases = [
            "invalid",
            "2026-12-14",
            "2026-12-14T01:00:00",
            "",
            None,
            123,
            True
        ]

        for value in cases:
            with self.subTest(value=value):
                record = self.make_record()
                record["archived_at"] = value

                self.assert_schema_error(
                    record,
                    "S06"
                )

    def test_valid_timezone_aware_timestamps(self):
        cases = [
            "2026-12-14T01:00:00Z",
            "2026-12-14T01:00:00+00:00",
            "2026-12-14T08:00:00+07:00",
            "2026-12-14T01:00:00.123Z"
        ]

        for value in cases:
            with self.subTest(value=value):
                record = self.make_record()

                record["timestamp"] = value
                record["archived_at"] = value

                self.assertEqual(
                    validator.validate_archive_schema(
                        record
                    ),
                    ()
                )

    def test_missing_waveform_fields(self):
        expected_fields = (
            "waveform",
            "sample_count",
            "window_seconds",
            "signal_type"
        )

        self.assertEqual(
            set(validator.WAVEFORM_FIELDS),
            set(expected_fields)
        )

        for field in expected_fields:
            with self.subTest(field=field):
                record = self.make_record()
                del record[field]

                self.assert_schema_error(
                    record,
                    "S07"
                )

    def test_confirmation_only_fields(self):
        cases = {
            "waveform_stored": True,
            "storage_file": "worker01.jsonl",
            "storage_status": "SAVED",
            "storage_completed_at":
                "2026-12-14T01:00:02Z"
        }

        self.assertEqual(
            set(validator.CONFIRMATION_ONLY_FIELDS),
            set(cases)
        )

        for field, value in cases.items():
            with self.subTest(field=field):
                record = self.make_record()
                record[field] = value

                self.assert_schema_error(
                    record,
                    "S08"
                )

    def test_multiple_schema_errors(self):
        record = self.make_record()

        record.update({
            "schema_version": "2.0",
            "event_type": "invalid",
            "station_id": "",
            "timestamp": "invalid"
        })

        errors = validator.validate_archive_schema(
            record
        )

        codes = {
            error.rule_id
            for error in errors
        }

        self.assertEqual(
            codes,
            {
                "S01",
                "S02",
                "S04",
                "S05"
            }
        )

    # ==========================================
# RECORD IDENTITY TESTS
# ==========================================

class TestRecordIdentity(unittest.TestCase):

    def assert_identity_error(
        self,
        record,
        rule_id,
        profile="strict"
    ):
        errors = validator.validate_record_identity(
            record,
            profile=profile
        )

        self.assertIn(
            rule_id,
            get_rule_ids(errors)
        )

    def test_valid_strict_identity(self):
        record = make_archive_record()

        self.assertEqual(
            validator.validate_record_identity(record),
            ()
        )

    def test_invalid_event_id(self):
        cases = [
            None,
            "",
            "   ",
            123,
            True,
            []
        ]

        for value in cases:
            with self.subTest(value=value):
                record = make_archive_record(
                    event_id=value
                )

                self.assert_identity_error(
                    record,
                    "I01"
                )

    def test_missing_run_id(self):
        cases = [
            None,
            "",
            "   ",
            123,
            True,
            []
        ]

        for value in cases:
            with self.subTest(value=value):
                record = make_archive_record()
                record["run_id"] = value

                self.assert_identity_error(
                    record,
                    "I02"
                )

    def test_invalid_sequence_type(self):
        cases = [
            None,
            True,
            False,
            1.0,
            "1",
            [],
            {}
        ]

        for value in cases:
            with self.subTest(value=value):
                record = make_archive_record()
                record["sequence"] = value

                self.assert_identity_error(
                    record,
                    "I03"
                )

    def test_sequence_out_of_range(self):
        cases = [
            -1,
            0,
            1000000,
            9999999
        ]

        for value in cases:
            with self.subTest(value=value):
                record = make_archive_record()
                record["sequence"] = value

                self.assert_identity_error(
                    record,
                    "I04"
                )

    def test_valid_sequence_boundaries(self):
        cases = [
            1,
            999999
        ]

        for value in cases:
            with self.subTest(value=value):
                record = make_archive_record(
                    sequence=value
                )

                self.assertEqual(
                    validator.validate_record_identity(
                        record
                    ),
                    ()
                )

    def test_invalid_strict_run_id(self):
        cases = [
            "a7f29c10",
            "A7F29C1",
            "A7F29C100",
            "G7F29C10",
            "SCALEARCH02",
            "A7F29C10 "
        ]

        for value in cases:
            with self.subTest(value=value):
                record = make_archive_record(
                    run_id=value
                )

                self.assert_identity_error(
                    record,
                    "I05"
                )

    def test_event_id_mismatch(self):
        cases = [
            "B8E39D20-000001",
            "A7F29C10-000002",
            "A7F29C10-1",
            "A7F29C10-ABC"
        ]

        for value in cases:
            with self.subTest(value=value):
                record = make_archive_record(
                    event_id=value
                )

                self.assert_identity_error(
                    record,
                    "I06"
                )

    def test_historical_run_id(self):
        record = make_archive_record(
            run_id="SCALEARCH02"
        )

        self.assertEqual(
            validator.validate_record_identity(
                record,
                profile="historical"
            ),
            ()
        )

        self.assert_identity_error(
            record,
            "I05",
            profile="strict"
        )

    def test_historical_nullable_identity(self):
        record = make_archive_record()

        record["run_id"] = None
        record["sequence"] = None

        self.assertEqual(
            validator.validate_record_identity(
                record,
                profile="historical"
            ),
            ()
        )

        errors = validator.validate_record_identity(
            record,
            profile="strict"
        )

        self.assertTrue(
            {"I02", "I03"}.issubset(
                get_rule_ids(errors)
            )
        )

    def test_in_scope_identity(self):
        record = make_archive_record()

        result = validator.inspect_record_identity(
            record,
            TARGET_RUN_ID
        )

        self.assertEqual(
            result.scope,
            "IN_SCOPE"
        )

        self.assertTrue(result.is_valid)

        self.assertEqual(
            result.event_id,
            "A7F29C10-000001"
        )

        self.assertEqual(
            result.run_id,
            TARGET_RUN_ID
        )

        self.assertEqual(
            result.sequence,
            1
        )

    def test_other_run_identity(self):
        cases = [
            OTHER_RUN_ID,
            "SCALEARCH02"
        ]

        for run_id in cases:
            with self.subTest(run_id=run_id):
                record = make_archive_record(
                    run_id=run_id
                )

                result = (
                    validator.inspect_record_identity(
                        record,
                        TARGET_RUN_ID
                    )
                )

                self.assertEqual(
                    result.scope,
                    "OTHER_RUN"
                )

                self.assertTrue(result.is_valid)
                self.assertEqual(result.errors, ())

    def test_target_identity_conflicts(self):
        cases = [
            {
                "event_id": "B8E39D20-000001",
                "run_id": TARGET_RUN_ID,
                "sequence": 1
            },
            {
                "event_id": "A7F29C10-000001",
                "run_id": OTHER_RUN_ID,
                "sequence": 1
            },
            {
                "event_id": "A7F29C10-000001",
                "run_id": TARGET_RUN_ID,
                "sequence": 2
            }
        ]

        for record in cases:
            with self.subTest(record=record):
                result = (
                    validator.inspect_record_identity(
                        record,
                        TARGET_RUN_ID
                    )
                )

                self.assertEqual(
                    result.scope,
                    "IN_SCOPE"
                )

                self.assertFalse(result.is_valid)

                self.assertIn(
                    "I08",
                    get_rule_ids(result.errors)
                )

    def test_malformed_target_prefix(self):
        cases = [
            "A7F29C10-ABC",
            "A7F29C10-",
            "A7F29C10-1",
            "A7F29C10-000000"
        ]

        for event_id in cases:
            with self.subTest(event_id=event_id):
                record = {
                    "event_id": event_id,
                    "run_id": None,
                    "sequence": None
                }

                result = (
                    validator.inspect_record_identity(
                        record,
                        TARGET_RUN_ID
                    )
                )

                self.assertEqual(
                    result.scope,
                    "IN_SCOPE"
                )

                self.assertFalse(result.is_valid)

                self.assertIn(
                    "I08",
                    get_rule_ids(result.errors)
                )

    def test_unresolved_identity(self):
        cases = [
            None,
            {},
            {
                "event_id": "invalid",
                "run_id": None
            },
            {
                "event_id": "B8E39D20-000001",
                "run_id": "C9F40E30",
                "sequence": 1
            }
        ]

        for record in cases:
            with self.subTest(record=record):
                result = (
                    validator.inspect_record_identity(
                        record,
                        TARGET_RUN_ID
                    )
                )

                self.assertEqual(
                    result.scope,
                    "UNRESOLVED"
                )

                self.assertFalse(result.is_valid)

                self.assertIn(
                    "I08",
                    get_rule_ids(result.errors)
                )

    def test_invalid_target_run_id(self):
        cases = [
            None,
            "",
            "invalid",
            "a7f29c10",
            "SCALEARCH02"
        ]

        for value in cases:
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    validator.inspect_record_identity(
                        make_archive_record(),
                        value
                    )

    # ==========================================
# NUMERIC VALIDATION TESTS
# ==========================================

class TestNumericValidation(unittest.TestCase):

    def assert_numeric_error(
        self,
        record,
        rule_id,
        profile="strict"
    ):
        errors = validator.validate_numeric_fields(
            record,
            profile=profile
        )

        self.assertIn(
            rule_id,
            get_rule_ids(errors)
        )

    def test_finite_number_helper_valid(self):
        cases = [
            0,
            1,
            -1,
            0.8,
            -0.8,
            1e100
        ]

        for value in cases:
            with self.subTest(value=value):
                self.assertTrue(
                    validator.is_finite_number(value)
                )

    def test_finite_number_helper_invalid(self):
        cases = [
            True,
            False,
            None,
            "0.8",
            [],
            {},
            float("nan"),
            float("inf"),
            float("-inf"),
            10 ** 1000
        ]

        for value in cases:
            with self.subTest(value=value):
                self.assertFalse(
                    validator.is_finite_number(value)
                )

    def test_valid_numeric_fields(self):
        for waveform_mode in [True, False]:
            with self.subTest(
                waveform_mode=waveform_mode
            ):
                record = make_archive_record(
                    waveform_mode=waveform_mode
                )

                self.assertEqual(
                    validator.validate_numeric_fields(
                        record
                    ),
                    ()
                )

    def test_invalid_amplitude(self):
        cases = [
            -1,
            None,
            True,
            False,
            "0.8",
            float("nan"),
            float("inf"),
            float("-inf")
        ]

        for value in cases:
            with self.subTest(value=value):
                record = make_archive_record(
                    amplitude=value
                )

                self.assert_numeric_error(
                    record,
                    "N01"
                )

    def test_valid_amplitude_values(self):
        cases = [
            0,
            0.0,
            0.01,
            0.8,
            1,
            100
        ]

        for value in cases:
            with self.subTest(value=value):
                record = make_archive_record(
                    amplitude=value
                )

                self.assertEqual(
                    validator.validate_numeric_fields(
                        record
                    ),
                    ()
                )

    def test_invalid_waveform_sampling_rate(self):
        cases = [
            0,
            -100,
            None,
            True,
            "100",
            float("nan"),
            float("inf")
        ]

        for value in cases:
            with self.subTest(value=value):
                record = make_archive_record(
                    sampling_rate=value
                )

                self.assert_numeric_error(
                    record,
                    "N02"
                )

    def test_amplitude_only_sampling_rate(self):
        valid_cases = [
            None,
            100,
            2.5
        ]

        for value in valid_cases:
            with self.subTest(valid_value=value):
                record = make_archive_record(
                    waveform_mode=False,
                    sampling_rate=value
                )

                self.assertEqual(
                    validator.validate_numeric_fields(
                        record
                    ),
                    ()
                )

        invalid_cases = [
            0,
            -100,
            True,
            "100",
            float("inf")
        ]

        for value in invalid_cases:
            with self.subTest(invalid_value=value):
                record = make_archive_record(
                    waveform_mode=False,
                    sampling_rate=value
                )

                self.assert_numeric_error(
                    record,
                    "N02"
                )

    def test_invalid_latitude(self):
        cases = [
            -90.01,
            90.01,
            True,
            "10.772",
            float("nan"),
            float("inf")
        ]

        for value in cases:
            with self.subTest(value=value):
                record = make_archive_record(
                    latitude=value
                )

                self.assert_numeric_error(
                    record,
                    "N03"
                )

    def test_invalid_longitude(self):
        cases = [
            -180.01,
            180.01,
            True,
            "106.698",
            float("nan"),
            float("inf")
        ]

        for value in cases:
            with self.subTest(value=value):
                record = make_archive_record(
                    longitude=value
                )

                self.assert_numeric_error(
                    record,
                    "N04"
                )

    def test_coordinate_boundaries(self):
        cases = [
            (-90, -180),
            (-90, 180),
            (90, -180),
            (90, 180),
            (0, 0)
        ]

        for latitude, longitude in cases:
            with self.subTest(
                latitude=latitude,
                longitude=longitude
            ):
                record = make_archive_record(
                    latitude=latitude,
                    longitude=longitude
                )

                self.assertEqual(
                    validator.validate_numeric_fields(
                        record
                    ),
                    ()
                )

    def test_boolean_numeric_fields(self):
        fields = [
            "amplitude",
            "sampling_rate",
            "latitude",
            "longitude",
            "sample_count",
            "window_seconds"
        ]

        for field in fields:
            for value in [True, False]:
                with self.subTest(
                    field=field,
                    value=value
                ):
                    record = make_archive_record()
                    record[field] = value

                    self.assert_numeric_error(
                        record,
                        "N05"
                    )

    def test_historical_nullable_numeric_fields(self):
        record = make_archive_record(
            waveform_mode=False,
            latitude=None,
            longitude=None,
            sampling_rate=None
        )

        self.assertEqual(
            validator.validate_numeric_fields(
                record,
                profile="historical"
            ),
            ()
        )

        record["amplitude"] = None

        self.assert_numeric_error(
            record,
            "N01",
            profile="historical"
        )

    # ==========================================
# WAVEFORM VALIDATION TESTS
# ==========================================

class TestWaveformValidation(unittest.TestCase):

    def assert_waveform_error(self, record, rule_id):
        errors = validator.validate_waveform_fields(
            record
        )

        self.assertIn(
            rule_id,
            get_rule_ids(errors)
        )

    def test_valid_waveform(self):
        record = make_archive_record()

        self.assertEqual(
            validator.validate_waveform_fields(record),
            ()
        )

    def test_amplitude_only_record(self):
        record = make_archive_record(
            waveform_mode=False
        )

        self.assertEqual(
            validator.validate_waveform_fields(record),
            ()
        )

    def test_invalid_waveform_container(self):
        cases = [
            None,
            [],
            "invalid",
            {},
            123,
            True
        ]

        for value in cases:
            with self.subTest(value=value):
                record = make_archive_record(
                    waveform=value
                )

                self.assert_waveform_error(
                    record,
                    "W01"
                )

    def test_invalid_waveform_samples(self):
        cases = [
            None,
            True,
            False,
            "0.8",
            [],
            {},
            float("nan"),
            float("inf"),
            float("-inf"),
            10 ** 1000
        ]

        for value in cases:
            with self.subTest(value=value):
                record = make_archive_record(
                    waveform=[0.1, value, -0.2, 0.3]
                )

                self.assert_waveform_error(
                    record,
                    "W02"
                )

    def test_valid_negative_waveform_samples(self):
        record = make_archive_record(
            waveform=[-0.1, -0.8, -0.2, -0.3]
        )

        self.assertEqual(
            validator.validate_waveform_fields(record),
            ()
        )

    def test_invalid_sample_count(self):
        cases = [
            None,
            0,
            -1,
            True,
            False,
            4.0,
            "4",
            []
        ]

        for value in cases:
            with self.subTest(value=value):
                record = make_archive_record(
                    sample_count=value
                )

                self.assert_waveform_error(
                    record,
                    "W03"
                )

    def test_sample_count_mismatch(self):
        cases = [1, 3, 5, 1000]

        for value in cases:
            with self.subTest(value=value):
                record = make_archive_record(
                    sample_count=value
                )

                self.assert_waveform_error(
                    record,
                    "W04"
                )

    def test_invalid_window_seconds(self):
        cases = [
            None,
            0,
            -1,
            True,
            False,
            "0.04",
            float("nan"),
            float("inf"),
            float("-inf")
        ]

        for value in cases:
            with self.subTest(value=value):
                record = make_archive_record(
                    window_seconds=value
                )

                self.assert_waveform_error(
                    record,
                    "W05"
                )

    def test_window_duration_mismatch(self):
        cases = [0.01, 0.05, 1, 10]

        for value in cases:
            with self.subTest(value=value):
                record = make_archive_record(
                    window_seconds=value
                )

                self.assert_waveform_error(
                    record,
                    "W06"
                )

    def test_window_duration_tolerance(self):
        valid_cases = [
            0.3,
            0.30000000000000004,
            0.3000000001
        ]

        for value in valid_cases:
            with self.subTest(value=value):
                record = make_archive_record(
                    waveform=[0.1, 0.2, 0.3],
                    sample_count=3,
                    sampling_rate=10,
                    window_seconds=value
                )

                self.assertEqual(
                    validator.validate_waveform_fields(
                        record
                    ),
                    ()
                )

        record = make_archive_record(
            waveform=[0.1, 0.2, 0.3],
            sample_count=3,
            sampling_rate=10,
            window_seconds=0.30001
        )

        self.assert_waveform_error(
            record,
            "W06"
        )

    def test_invalid_signal_type(self):
        cases = [
            None,
            "",
            "unknown",
            "P_WAVE",
            123,
            True,
            []
        ]

        for value in cases:
            with self.subTest(value=value):
                record = make_archive_record(
                    signal_type=value
                )

                self.assert_waveform_error(
                    record,
                    "W07"
                )

    def test_valid_default_signal_types(self):
        for value in ["noise", "p_wave"]:
            with self.subTest(value=value):
                record = make_archive_record(
                    signal_type=value
                )

                self.assertEqual(
                    validator.validate_waveform_fields(
                        record
                    ),
                    ()
                )

    def test_custom_signal_types(self):
        record = make_archive_record(
            signal_type="s_wave"
        )

        self.assert_waveform_error(
            record,
            "W07"
        )

        errors = validator.validate_waveform_fields(
            record,
            allowed_signal_types=frozenset({
                "noise",
                "p_wave",
                "s_wave"
            })
        )

        self.assertEqual(errors, ())

    def test_flexible_waveform_sizes(self):
        cases = [
            (50, 500),
            (100, 1000),
            (200, 2000),
            (500, 5000),
            (1000, 20000),
            (2.5, 5)
        ]

        for sampling_rate, sample_count in cases:
            with self.subTest(
                sampling_rate=sampling_rate,
                sample_count=sample_count
            ):
                record = make_archive_record(
                    waveform=[0.1] * sample_count,
                    sample_count=sample_count,
                    sampling_rate=sampling_rate,
                    window_seconds=(
                        sample_count / sampling_rate
                    )
                )

                self.assertEqual(
                    validator.validate_signal_content(
                        record
                    ),
                    ()
                )

    # ==========================================
# RECORD DIAGNOSTICS TESTS
# ==========================================

class TestRecordDiagnostics(unittest.TestCase):

    def validate(self, record):
        return validator.validate_source_line(
            make_source_line(record),
            TARGET_RUN_ID
        )

    def test_valid_record_classification(self):
        result = self.validate(
            make_archive_record()
        )

        self.assertTrue(result.is_valid)
        self.assertFalse(result.is_invalid)
        self.assertFalse(result.is_excluded)

        self.assertEqual(
            result.classification,
            "VALID"
        )

        self.assertEqual(
            result.scope,
            "IN_SCOPE"
        )

        self.assertEqual(result.errors, ())
        self.assertEqual(result.warnings, ())

    def test_invalid_record_classification(self):
        result = self.validate(
            make_archive_record(amplitude=-1)
        )

        self.assertTrue(result.is_invalid)
        self.assertFalse(result.is_valid)
        self.assertFalse(result.is_excluded)

        self.assertEqual(
            result.classification,
            "INVALID"
        )

        self.assertEqual(
            result.scope,
            "IN_SCOPE"
        )

        self.assertEqual(
            get_rule_ids(result.errors),
            {"N01"}
        )

    def test_excluded_record_classification(self):
        record = make_archive_record(
            run_id=OTHER_RUN_ID
        )

        result = self.validate(record)

        self.assertTrue(result.is_excluded)
        self.assertFalse(result.is_invalid)
        self.assertFalse(result.is_valid)

        self.assertEqual(
            result.classification,
            "EXCLUDED"
        )

        self.assertEqual(
            result.scope,
            "OTHER_RUN"
        )

        self.assertEqual(result.errors, ())

    def test_exclusion_before_schema_validation(self):
        record = {
            "event_id": "DOCKERBINDTEST-000001",
            "run_id": "DOCKERBINDTEST",
            "sequence": 1
        }

        result = self.validate(record)

        self.assertTrue(result.is_excluded)

        self.assertEqual(
            result.scope,
            "OTHER_RUN"
        )

        self.assertEqual(result.errors, ())

    def test_malformed_json_diagnostics(self):
        source = validator.SourceLine(
            source_file="broken.jsonl",
            line_number=7,
            raw_bytes=b"{"
        )

        result = validator.validate_source_line(
            source,
            TARGET_RUN_ID
        )

        self.assertTrue(result.is_invalid)

        self.assertTrue(
            result.is_unattributed_invalid
        )

        self.assertEqual(
            result.scope,
            "UNRESOLVED"
        )

        self.assertEqual(
            get_rule_ids(result.errors),
            {"J03", "I08"}
        )

        self.assertEqual(
            result.source_file,
            "broken.jsonl"
        )

        self.assertEqual(
            result.line_number,
            7
        )

        self.assertIsNone(result.event_id)

    def test_unresolved_identity_diagnostics(self):
        record = {
            "event_id": "invalid",
            "run_id": None
        }

        result = self.validate(record)

        self.assertTrue(result.is_invalid)

        self.assertTrue(
            result.is_unattributed_invalid
        )

        self.assertEqual(
            result.scope,
            "UNRESOLVED"
        )

        self.assertIn(
            "I08",
            get_rule_ids(result.errors)
        )

    def test_target_conflict_not_excluded(self):
        record = make_archive_record()

        record["run_id"] = OTHER_RUN_ID

        result = self.validate(record)

        self.assertTrue(result.is_invalid)
        self.assertFalse(result.is_excluded)

        self.assertFalse(
            result.is_unattributed_invalid
        )

        self.assertEqual(
            result.scope,
            "IN_SCOPE"
        )

        self.assertEqual(
            get_rule_ids(result.errors),
            {"I06", "I08"}
        )

    def test_multiple_validation_errors(self):
        record = make_archive_record(
            schema_version="2.0",
            amplitude=-1,
            latitude=100,
            sample_count=3
        )

        result = self.validate(record)

        self.assertTrue(result.is_invalid)

        self.assertEqual(
            get_rule_ids(result.errors),
            {
                "S01",
                "N01",
                "N03",
                "W04",
                "W06"
            }
        )

    def test_unknown_field_warning(self):
        record = make_archive_record(
            custom_metadata="test"
        )

        result = self.validate(record)

        self.assertTrue(result.is_valid)
        self.assertEqual(result.errors, ())

        self.assertEqual(
            len(result.warnings),
            1
        )

        self.assertIn(
            "custom_metadata",
            result.warnings[0]
        )

    def test_source_information_preserved(self):
        record = make_archive_record(
            sequence=15,
            amplitude=-1
        )

        source = make_source_line(
            record,
            source_file="worker01/data.jsonl",
            line_number=20
        )

        result = validator.validate_source_line(
            source,
            TARGET_RUN_ID
        )

        self.assertEqual(
            result.source_file,
            "worker01/data.jsonl"
        )

        self.assertEqual(result.line_number, 20)

        self.assertEqual(
            result.event_id,
            "A7F29C10-000015"
        )

        self.assertEqual(
            result.run_id,
            TARGET_RUN_ID
        )

        self.assertEqual(result.sequence, 15)

    def test_diagnostics_json_serialization(self):
        record = make_archive_record(
            amplitude=-1,
            custom_metadata="test"
        )

        result = self.validate(record)

        data = result.to_dict()

        serialized = json.dumps(
            data,
            ensure_ascii=False,
            allow_nan=False
        )

        self.assertEqual(
            json.loads(serialized),
            data
        )

        self.assertEqual(
            set(data),
            {
                "source_file",
                "line_number",
                "event_id",
                "run_id",
                "sequence",
                "scope",
                "classification",
                "errors",
                "warnings"
            }
        )

        self.assertIsInstance(
            data["errors"],
            list
        )

        self.assertIsInstance(
            data["warnings"],
            list
        )

    def test_compact_diagnostics(self):
        record = make_archive_record(
            waveform=[0.1] * 1000,
            sample_count=999,
            sampling_rate=100,
            window_seconds=10
        )

        source = make_source_line(record)

        result = validator.validate_source_line(
            source,
            TARGET_RUN_ID
        )

        data = result.to_dict()

        self.assertTrue(result.is_invalid)

        for field in [
            "waveform",
            "record",
            "raw_bytes"
        ]:
            self.assertNotIn(field, data)

        diagnostic_bytes = json.dumps(
            data
        ).encode("utf-8")

        self.assertLess(
            len(diagnostic_bytes),
            len(source.raw_bytes)
        )

    # ==========================================
# STORAGE VALIDATION TESTS
# ==========================================

class TestStorageValidation(unittest.TestCase):

    def setUp(self):
        from tempfile import TemporaryDirectory
        from pathlib import Path

        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def encode(self, record):
        return (
            json.dumps(
                record,
                ensure_ascii=False,
                allow_nan=False
            ) + "\n"
        ).encode("utf-8")

    def write_file(self, name, content):
        path = self.root / name
        path.parent.mkdir(
            parents=True,
            exist_ok=True
        )
        path.write_bytes(content)
        return path

    def validate_storage(self):
        return list(
            validator.iter_validation_results(
                self.root,
                TARGET_RUN_ID
            )
        )

    def test_empty_storage(self):
        self.assertEqual(
            self.validate_storage(),
            []
        )

    def test_missing_storage(self):
        missing = self.root / "missing"

        rows = list(
            validator.iter_validation_results(
                missing,
                TARGET_RUN_ID
            )
        )

        self.assertEqual(len(rows), 1)

        self.assertIsInstance(
            rows[0],
            validator.FileValidationResult
        )

        self.assertIsNone(rows[0].source_file)

        self.assertEqual(
            get_rule_ids(rows[0].errors),
            {"F01"}
        )

        self.assertFalse(missing.exists())

    def test_storage_path_is_file(self):
        path = self.write_file(
            "not_directory.txt",
            b"test"
        )

        rows = list(
            validator.iter_validation_results(
                path,
                TARGET_RUN_ID
            )
        )

        self.assertEqual(len(rows), 1)

        self.assertIsInstance(
            rows[0],
            validator.FileValidationResult
        )

        self.assertEqual(
            get_rule_ids(rows[0].errors),
            {"F01"}
        )

    def test_all_valid_records(self):
        for worker in range(1, 4):
            content = b""

            for index in range(1, 4):
                sequence = (worker - 1) * 3 + index

                content += self.encode(
                    make_archive_record(
                        sequence=sequence
                    )
                )

            self.write_file(
                f"worker{worker}.jsonl",
                content
            )

        rows = self.validate_storage()

        self.assertEqual(len(rows), 9)

        self.assertTrue(
            all(r.is_valid for r in rows)
        )

        self.assertEqual(
            len({r.event_id for r in rows}),
            9
        )

    def test_all_other_run_records(self):
        content = b"".join(
            self.encode(
                make_archive_record(
                    run_id=OTHER_RUN_ID,
                    sequence=i
                )
            )
            for i in range(1, 6)
        )

        self.write_file(
            "other_run.jsonl",
            content
        )

        rows = self.validate_storage()

        self.assertEqual(len(rows), 5)

        self.assertTrue(
            all(r.is_excluded for r in rows)
        )

        self.assertTrue(
            all(not r.errors for r in rows)
        )

    def test_mixed_storage_classification(self):
        from collections import Counter

        other = make_archive_record(
            run_id=OTHER_RUN_ID
        )

        conflict = make_archive_record(
            sequence=4
        )

        conflict["run_id"] = OTHER_RUN_ID

        self.write_file(
            "worker01.jsonl",
            self.encode(
                make_archive_record(sequence=1)
            )
            + self.encode(
                make_archive_record(
                    sequence=2,
                    amplitude=-1
                )
            )
            + b"{\n"
            + self.encode(other)
            + self.encode(
                make_archive_record(sequence=3)
            )
        )

        self.write_file(
            "worker02.jsonl",
            self.encode(conflict)
            + self.encode(
                make_archive_record(
                    sequence=5,
                    custom_metadata="test"
                )
            )
            + self.encode(other)
            + b"\n"
            + self.encode(
                make_archive_record(sequence=6)
            )
        )

        rows = self.validate_storage()

        counts = Counter(
            r.classification for r in rows
        )

        self.assertEqual(
            counts,
            {
                "VALID": 4,
                "INVALID": 4,
                "EXCLUDED": 2
            }
        )

        self.assertEqual(
            sum(
                r.is_unattributed_invalid
                for r in rows
            ),
            2
        )

        self.assertEqual(
            sum(bool(r.warnings) for r in rows),
            1
        )

    def test_deterministic_source_order(self):
        self.write_file(
            "z.jsonl",
            b"{}\n{}\n"
        )

        self.write_file(
            "a.jsonl",
            b"{}\n{}\n{}\n"
        )

        rows = self.validate_storage()

        actual = [
            (r.source_file, r.line_number)
            for r in rows
        ]

        self.assertEqual(
            actual,
            [
                ("a.jsonl", 1),
                ("a.jsonl", 2),
                ("a.jsonl", 3),
                ("z.jsonl", 1),
                ("z.jsonl", 2)
            ]
        )

    def test_relative_source_paths(self):
        self.write_file(
            "worker01/data.jsonl",
            b"{}\n"
        )

        self.write_file(
            "worker02/data.jsonl",
            b"{}\n"
        )

        rows = self.validate_storage()

        self.assertEqual(
            [r.source_file for r in rows],
            [
                "worker01/data.jsonl",
                "worker02/data.jsonl"
            ]
        )

    def test_discovery_failure(self):
        from unittest.mock import patch

        with patch.object(
            validator,
            "discover_jsonl_files",
            side_effect=PermissionError(
                "Simulated discovery failure"
            )
        ):
            rows = self.validate_storage()

        self.assertEqual(len(rows), 1)

        self.assertIsInstance(
            rows[0],
            validator.FileValidationResult
        )

        self.assertIsNone(rows[0].source_file)

        self.assertEqual(
            get_rule_ids(rows[0].errors),
            {"F03"}
        )

    def test_continue_after_file_failure(self):
        from unittest.mock import patch

        self.write_file(
            "a.jsonl",
            b"{}\n"
        )

        self.write_file(
            "b.jsonl",
            b"{}\n{}\n"
        )

        original = validator.iter_jsonl_file

        def fake_reader(file_path, root):
            if file_path.name == "a.jsonl":
                raise PermissionError(
                    "Simulated read failure"
                )

            yield from original(
                file_path,
                root
            )

        with patch.object(
            validator,
            "iter_jsonl_file",
            side_effect=fake_reader
        ):
            rows = self.validate_storage()

        self.assertEqual(len(rows), 3)

        self.assertIsInstance(
            rows[0],
            validator.FileValidationResult
        )

        self.assertEqual(
            rows[0].source_file,
            "a.jsonl"
        )

        self.assertEqual(
            get_rule_ids(rows[0].errors),
            {"F03"}
        )

        for row in rows[1:]:
            self.assertIsInstance(
                row,
                validator.RecordValidationResult
            )

            self.assertEqual(
                row.source_file,
                "b.jsonl"
            )

    def test_mid_file_failure(self):
        from unittest.mock import patch

        self.write_file(
            "a.jsonl",
            b"{}\n{}\n"
        )

        self.write_file(
            "b.jsonl",
            b"{}\n"
        )

        original = validator.iter_jsonl_file

        def fake_reader(file_path, root):
            if file_path.name == "a.jsonl":
                yield validator.SourceLine(
                    "a.jsonl",
                    1,
                    b"{}"
                )

                raise OSError(
                    "Simulated mid-file failure"
                )

            yield from original(
                file_path,
                root
            )

        with patch.object(
            validator,
            "iter_jsonl_file",
            side_effect=fake_reader
        ):
            rows = self.validate_storage()

        self.assertEqual(len(rows), 3)

        self.assertIsInstance(
            rows[0],
            validator.RecordValidationResult
        )

        self.assertEqual(
            rows[0].source_file,
            "a.jsonl"
        )

        self.assertEqual(
            rows[0].line_number,
            1
        )

        self.assertIsInstance(
            rows[1],
            validator.FileValidationResult
        )

        self.assertEqual(
            rows[1].source_file,
            "a.jsonl"
        )

        self.assertEqual(
            get_rule_ids(rows[1].errors),
            {"F03"}
        )

        self.assertIsInstance(
            rows[2],
            validator.RecordValidationResult
        )

        self.assertEqual(
            rows[2].source_file,
            "b.jsonl"
        )

    def test_invalid_target_configuration(self):
        cases = [
            None,
            "",
            "invalid",
            "a7f29c10",
            "SCALEARCH02"
        ]

        for run_id in cases:
            with self.subTest(run_id=run_id):
                with self.assertRaises(ValueError):
                    list(
                        validator.iter_validation_results(
                            self.root,
                            run_id
                        )
                    )

    def test_repeated_validation_results(self):
        self.write_file(
            "worker01.jsonl",
            self.encode(make_archive_record())
            + b"{\n"
        )

        self.write_file(
            "worker02.jsonl",
            self.encode(
                make_archive_record(
                    run_id=OTHER_RUN_ID
                )
            )
        )

        results = [
            [
                row.to_dict()
                for row in self.validate_storage()
            ]
            for _ in range(3)
        ]

        self.assertEqual(len(results[0]), 3)

        self.assertEqual(
            results[0],
            results[1]
        )

        self.assertEqual(
            results[1],
            results[2]
        )

    def test_streaming_generator(self):
        from types import GeneratorType

        self.write_file(
            "worker01.jsonl",
            self.encode(make_archive_record())
        )

        reader = validator.iter_validation_results(
            self.root,
            TARGET_RUN_ID
        )

        self.addCleanup(reader.close)

        self.assertIsInstance(
            reader,
            GeneratorType
        )

        first = next(reader)

        self.assertTrue(first.is_valid)

        self.assertEqual(
            first.line_number,
            1
        )

        with self.assertRaises(StopIteration):
            next(reader)

    def test_source_files_unchanged(self):
        import hashlib

        self.write_file(
            "worker01.jsonl",
            self.encode(make_archive_record())
        )

        self.write_file(
            "worker02.jsonl",
            b"{\n"
        )

        self.write_file(
            "metadata.txt",
            b"original metadata"
        )

        def snapshot():
            return {
                path.relative_to(
                    self.root
                ).as_posix(): hashlib.sha256(
                    path.read_bytes()
                ).hexdigest()
                for path in self.root.rglob("*")
                if path.is_file()
            }

        before = snapshot()

        rows = self.validate_storage()

        after = snapshot()

        self.assertEqual(len(rows), 2)

        self.assertEqual(
            before,
            after
        )

    def test_unexpected_validator_error_propagates(self):
        from unittest.mock import patch

        self.write_file(
            "worker01.jsonl",
            self.encode(make_archive_record())
        )

        with patch.object(
            validator,
            "validate_source_line",
            side_effect=ValueError(
                "Unexpected validator failure"
            )
        ):
            with self.assertRaisesRegex(
                ValueError,
                "Unexpected validator failure"
            ):
                self.validate_storage()

if __name__ == "__main__":

    unittest.main(verbosity=2)