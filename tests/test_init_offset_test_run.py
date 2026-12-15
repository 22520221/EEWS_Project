import csv
import hashlib
import json
import shutil
import unittest

from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import UUID

from experiments import init_offset_test_run as initializer


class TestOffsetRunInitialization(unittest.TestCase):

    def setUp(self):
        self.temp_dir = TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        self.root = Path(self.temp_dir.name)

        self.runs_dir = self.root / "runs"
        self.runs_dir.mkdir()

        self.templates_dir = self.root / "templates"

        shutil.copytree(
            initializer.TEMPLATES_DIR,
            self.templates_dir,
        )

    def create_run(self, scenario="NORMAL"):
        return initializer.initialize_run(
            scenario_id=scenario,
            runs_dir=self.runs_dir,
            templates_dir=self.templates_dir,
        )

    def read_json(self, path):
        return json.loads(
            path.read_text(encoding="utf-8-sig")
        )

    def read_csv(self, path):
        with path.open(
            encoding="utf-8-sig",
            newline="",
        ) as file:
            return list(csv.reader(file))

    def snapshot_files(self, directory):
        return {
            path.relative_to(directory).as_posix():
            hashlib.sha256(path.read_bytes()).hexdigest()
            for path in directory.rglob("*")
            if path.is_file()
        }

    def test_01_directory_structure(self):
        run_dir, manifest = self.create_run()

        expected_dirs = {
            "expected",
            "actual",
            "snapshots",
            "logs",
            "reports",
        }

        actual_dirs = {
            path.name
            for path in run_dir.iterdir()
            if path.is_dir()
        }

        expected_files = {
            "manifest.json",
            "expected/events.csv",
            "reports/summary.csv",
            "reports/validation.json",
        }

        actual_files = {
            path.relative_to(run_dir).as_posix()
            for path in run_dir.rglob("*")
            if path.is_file()
        }

        self.assertEqual(actual_dirs, expected_dirs)
        self.assertEqual(actual_files, expected_files)

    def test_02_identity_consistency(self):
        run_dir, manifest = self.create_run()

        stored_manifest = self.read_json(
            run_dir / "manifest.json"
        )

        validation = self.read_json(
            run_dir / "reports" / "validation.json"
        )

        self.assertEqual(
            stored_manifest["identity"],
            validation["identity"],
        )

        self.assertEqual(
            manifest["identity"],
            stored_manifest["identity"],
        )

        self.assertEqual(
            manifest["identity"]["scenario_id"],
            "NORMAL",
        )

        self.assertEqual(
            manifest["identity"]["test_id"],
            run_dir.name,
        )

        self.assertRegex(
            manifest["identity"]["run_id"],
            r"^[0-9A-F]{8}$",
        )

    def test_03_initial_status(self):
        run_dir, manifest = self.create_run()

        validation = self.read_json(
            run_dir / "reports" / "validation.json"
        )

        self.assertEqual(
            manifest["execution"]["status"],
            "CREATED",
        )

        self.assertEqual(
            manifest["validation"]["status"],
            "NOT_RUN",
        )

        self.assertEqual(
            validation["validation"]["status"],
            "NOT_RUN",
        )

        self.assertIsNone(
            manifest["execution"]["started_at"]
        )

        self.assertIsNone(
            manifest["execution"]["finished_at"]
        )

        created_at = datetime.fromisoformat(
            manifest["execution"]["created_at"]
        )

        self.assertIsNotNone(created_at.tzinfo)

        for source in validation["sources"].values():
            self.assertEqual(
                source["status"],
                "NOT_RUN",
            )

            self.assertIsNone(
                source["actual_records"]
            )

            self.assertIsNone(
                source["completeness_percent"]
            )

    def test_04_csv_headers(self):
        run_dir, _ = self.create_run()

        expected_rows = self.read_csv(
            run_dir / "expected" / "events.csv"
        )

        expected_template = self.read_csv(
            self.templates_dir
            / "expected_events.template.csv"
        )

        summary_rows = self.read_csv(
            run_dir / "reports" / "summary.csv"
        )

        summary_template = self.read_csv(
            self.templates_dir
            / "validation_summary.template.csv"
        )

        self.assertEqual(
            expected_rows,
            expected_template,
        )

        self.assertEqual(
            summary_rows,
            summary_template,
        )

        self.assertEqual(len(expected_rows), 1)
        self.assertEqual(len(summary_rows), 1)

        self.assertEqual(len(expected_rows[0]), 16)
        self.assertEqual(len(summary_rows[0]), 19)

    def test_05_independent_validation_sources(self):
        _, manifest = self.create_run()

        template = self.read_json(
            self.templates_dir
            / "validation.template.json"
        )

        validation = initializer.prepare_validation(
            template,
            manifest,
        )

        self.assertNotIn(
            "source_result_template",
            validation,
        )

        self.assertEqual(
            set(validation["sources"]),
            set(initializer.SOURCE_NAMES),
        )

        raw = validation["sources"]["seismic_raw"]
        storage = validation["sources"]["storage_events"]

        raw["details"]["missing_ids"].append(
            "TEST-EVENT"
        )

        self.assertEqual(
            storage["details"]["missing_ids"],
            [],
        )

        self.assertEqual(
            template["source_result_template"]
            ["details"]["missing_ids"],
            [],
        )

    def test_06_sequential_runs(self):
        first_dir, first = self.create_run()
        second_dir, second = self.create_run()

        recovery_dir, recovery = self.create_run(
            "RECOVERY"
        )

        self.assertEqual(
            first_dir.name,
            "NORMAL-001",
        )

        self.assertEqual(
            second_dir.name,
            "NORMAL-002",
        )

        self.assertEqual(
            recovery_dir.name,
            "RECOVERY-001",
        )

        run_ids = {
            first["identity"]["run_id"],
            second["identity"]["run_id"],
            recovery["identity"]["run_id"],
        }

        self.assertEqual(len(run_ids), 3)

    def test_07_preserve_existing_evidence(self):
        first_dir, _ = self.create_run()

        evidence = first_dir / "logs" / "evidence.log"

        evidence.write_text(
            "Existing experiment evidence\n",
            encoding="utf-8",
        )

        before = self.snapshot_files(first_dir)

        self.create_run()
        self.create_run("RECOVERY")

        after = self.snapshot_files(first_dir)

        self.assertEqual(before, after)

    def test_08_prevent_overwrite(self):
        first_dir, _ = self.create_run()

        before = self.snapshot_files(first_dir)

        with patch.object(
            initializer,
            "generate_test_id",
            return_value=first_dir.name,
        ):
            with self.assertRaises(FileExistsError):
                self.create_run()

        after = self.snapshot_files(first_dir)

        self.assertEqual(before, after)

        self.assertEqual(
            len(list(self.runs_dir.iterdir())),
            1,
        )

    def test_09_invalid_scenario_ids(self):
        invalid_values = [
            "",
            "normal",
            "NORMAL TEST",
            "../NORMAL",
            "NORMAL/TEST",
            "NORMAL--TEST",
            "-NORMAL",
            "NORMAL-",
            "123",
        ]

        for value in invalid_values:
            with self.subTest(scenario=value):
                with self.assertRaises(ValueError):
                    self.create_run(value)

        self.assertEqual(
            list(self.runs_dir.iterdir()),
            [],
        )

    def test_10_test_id_limit(self):
        (self.runs_dir / "NORMAL-999").mkdir()

        with self.assertRaises(ValueError):
            self.create_run()

        self.assertEqual(
            len(list(self.runs_dir.iterdir())),
            1,
        )

    def test_11_duplicate_existing_run_ids(self):
        first_dir, first = self.create_run()
        second_dir, second = self.create_run()

        second["identity"]["run_id"] = (
            first["identity"]["run_id"]
        )

        manifest_path = second_dir / "manifest.json"

        manifest_path.write_text(
            json.dumps(second),
            encoding="utf-8",
        )

        with self.assertRaises(ValueError):
            self.create_run()

        self.assertEqual(
            len(list(self.runs_dir.iterdir())),
            2,
        )

    def test_12_retry_run_id_collision(self):
        existing_ids = {"A7F29C10"}

        generated_values = [
            UUID("a7f29c10-0000-4000-8000-000000000001"),
            UUID("b8e39d20-0000-4000-8000-000000000002"),
        ]

        with patch.object(
            initializer.uuid,
            "uuid4",
            side_effect=generated_values,
        ) as mock_uuid:

            run_id = initializer.generate_run_id(
                existing_ids
            )

        self.assertEqual(run_id, "B8E39D20")
        self.assertEqual(mock_uuid.call_count, 2)

    def test_13_missing_template(self):
        template_path = (
            self.templates_dir
            / "manifest.template.json"
        )

        template_path.unlink()

        with self.assertRaises(FileNotFoundError):
            self.create_run()

        self.assertEqual(
            list(self.runs_dir.iterdir()),
            [],
        )

    def test_14_invalid_json_template(self):
        template_path = (
            self.templates_dir
            / "manifest.template.json"
        )

        template_path.write_text(
            "{ invalid json",
            encoding="utf-8",
        )

        with self.assertRaises(ValueError):
            self.create_run()

        self.assertEqual(
            list(self.runs_dir.iterdir()),
            [],
        )

    def test_15_invalid_csv_template(self):
        template_path = (
            self.templates_dir
            / "expected_events.template.csv"
        )

        template_path.write_text(
            "event_id,run_id,event_id\n",
            encoding="utf-8",
        )

        with self.assertRaises(ValueError):
            self.create_run()

        self.assertEqual(
            list(self.runs_dir.iterdir()),
            [],
        )

    def test_16_cleanup_after_write_failure(self):
        first_dir, _ = self.create_run()

        before = self.snapshot_files(first_dir)

        with patch.object(
            initializer,
            "write_csv_header",
            side_effect=OSError("Simulated write failure"),
        ):
            with self.assertRaises(OSError):
                self.create_run()

        self.assertFalse(
            (self.runs_dir / "NORMAL-002").exists()
        )

        self.assertEqual(
            before,
            self.snapshot_files(first_dir),
        )

        self.assertEqual(
            len(list(self.runs_dir.iterdir())),
            1,
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)