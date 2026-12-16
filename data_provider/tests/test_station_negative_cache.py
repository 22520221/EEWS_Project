
import json
import sys
import tempfile
import unittest

from datetime import datetime, timezone, timedelta
from pathlib import Path


sys.path.insert(
    0,
    str(Path(__file__).resolve().parent.parent),
)

from station_negative_cache import (
    negative_cache_path,
    save_negative_cache,
    read_negative_cache,
    clear_negative_cache,
)


class TestStationNegativeCache(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()

        self.addCleanup(self.temp_dir.cleanup)

        self.xml_path = (
            Path(self.temp_dir.name)
            / "us7000u6fx_test.xml"
        )

        self.event_id = "us7000u6fx"
        self.provider = "geofon"

    def save(self):
        return save_negative_cache(
            self.xml_path,
            self.event_id,
            self.provider,
            "Simulated NO_DATA",
            86400,
        )

    def read(self):
        return read_negative_cache(
            self.xml_path,
            self.event_id,
            self.provider,
        )

    def test_01_save_negative_cache(self):
        path = self.save()

        self.assertTrue(path.is_file())

        self.assertEqual(
            path.name,
            "us7000u6fx_test.no_data.json",
        )

    def test_02_valid_negative_cache(self):
        self.save()

        record = self.read()

        self.assertIsNotNone(record)

        self.assertEqual(
            record["status"],
            "NO_DATA",
        )

        self.assertEqual(
            record["ttl_seconds"],
            86400,
        )

    def test_03_missing_cache(self):
        self.assertIsNone(self.read())

    def test_04_expired_cache(self):
        path = self.save()

        record = json.loads(
            path.read_text(encoding="utf-8")
        )

        now = datetime.now(timezone.utc)

        record["created_at"] = (
            now - timedelta(hours=25)
        ).isoformat()

        record["expires_at"] = (
            now - timedelta(hours=1)
        ).isoformat()

        path.write_text(
            json.dumps(record),
            encoding="utf-8",
        )

        self.assertIsNone(self.read())

    def test_05_corrupted_cache(self):
        path = negative_cache_path(
            self.xml_path
        )

        path.write_text(
            "INVALID JSON",
            encoding="utf-8",
        )

        self.assertIsNone(self.read())

    def test_06_wrong_event(self):
        self.save()

        result = read_negative_cache(
            self.xml_path,
            "different_event",
            self.provider,
        )

        self.assertIsNone(result)

    def test_07_wrong_provider(self):
        self.save()

        result = read_negative_cache(
            self.xml_path,
            self.event_id,
            "earthscope",
        )

        self.assertIsNone(result)

    def test_08_query_isolation(self):
        self.save()

        other_path = (
            self.xml_path.parent
            / "us7000u6fx_other_query.xml"
        )

        result = read_negative_cache(
            other_path,
            self.event_id,
            self.provider,
        )

        self.assertIsNone(result)

    def test_09_clear_negative_cache(self):
        path = self.save()

        clear_negative_cache(self.xml_path)

        self.assertFalse(path.exists())

        self.assertIsNone(self.read())

    def test_10_invalid_ttl(self):
        with self.assertRaises(ValueError):
            save_negative_cache(
                self.xml_path,
                self.event_id,
                self.provider,
                "NO_DATA",
                0,
            )

    def test_11_changed_ttl(self):
        path = self.save()

        record = json.loads(
            path.read_text(encoding="utf-8")
        )

        now = datetime.now(timezone.utc)

        record["created_at"] = (
            now - timedelta(hours=2)
        ).isoformat()

        record["expires_at"] = (
            now + timedelta(hours=22)
        ).isoformat()

        path.write_text(
            json.dumps(record),
            encoding="utf-8",
        )

        result = read_negative_cache(
            self.xml_path,
            self.event_id,
            self.provider,
            ttl_seconds=3600,
        )

        self.assertIsNone(result)


if __name__ == "__main__":
    unittest.main(verbosity=2)
