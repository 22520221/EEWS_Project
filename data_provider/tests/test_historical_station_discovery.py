import copy
import sys
import tempfile
import unittest

from pathlib import Path
from unittest.mock import Mock, patch

from obspy import read_inventory

from obspy.clients.fdsn.header import (
    FDSNException,
    FDSNNoDataException,
    FDSNTimeoutException,
    FDSNBadRequestException,
    FDSNServiceUnavailableException,
    FDSNTooManyRequestsException,
)


sys.path.insert(
    0,
    str(Path(__file__).resolve().parent.parent),
)

from disk_space_guard import (
    InsufficientDiskSpaceError,
)

import historical_station_selector as selector

from historical_event_selector import (
    PROJECT_ROOT,
    load_config,
)

from station_negative_cache import (
    negative_cache_path,
    save_negative_cache,
)

class TestHistoricalStationDiscovery(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.original_config = load_config()

        cls.event = selector.load_selected_events(
            cls.original_config,
            "PILOT",
        )[0]

        query = selector.build_station_query(
            cls.event,
            cls.original_config,
            "geofon",
        )

        source_path = selector.build_cache_path(
            cls.event,
            cls.original_config,
            "geofon",
            query,
        )

        if not source_path.is_file():
            raise FileNotFoundError(source_path)

        cls.inventory = read_inventory(
            str(source_path),
            format="STATIONXML",
        )

        cls.expected_counts = (
            selector.inventory_counts(cls.inventory)
        )

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()

        self.addCleanup(self.temp_dir.cleanup)

        self.config = copy.deepcopy(
            self.original_config
        )

        self.config["dataset_root"] = (
            self.temp_dir.name
        )

        self.config["collection"][
            "request_interval_seconds"
        ] = 0

        self.config["collection"][
            "retry_delay_seconds"
        ] = 0

        self.config["collection"][
            "max_retries"
        ] = 3

        self.config["collection"][
            "resume_enabled"
        ] = True

        # Use a temporary project root so that
        # production metadata is never modified.
        self.root_patch = patch.object(
            selector,
            "PROJECT_ROOT",
            Path(self.temp_dir.name),
        )

        self.root_patch.start()

        self.addCleanup(self.root_patch.stop)

        self.disk_guard_patch = patch.object(
            selector,
            "ensure_disk_space",
        )

        self.mock_disk_guard = (
            self.disk_guard_patch.start()
        )

        self.addCleanup(
            self.disk_guard_patch.stop
        )

        self.client = Mock()

        self.clients = {
            "geofon": self.client,
        }

        self.query = selector.build_station_query(
            self.event,
            self.config,
            "geofon",
        )

        self.cache_path = selector.build_cache_path(
            self.event,
            self.config,
            "geofon",
            self.query,
        )

    def discover(self, refresh=False):
        return selector.discover_inventory(
            self.event,
            self.config,
            "geofon",
            self.clients,
            refresh=refresh,
        )

    def test_01_successful_download(self):
        self.client.get_stations.return_value = (
            self.inventory
        )

        inventory, record = self.discover()

        self.assertIsNotNone(inventory)

        self.assertEqual(
            record["status"],
            "DOWNLOADED",
        )

        self.assertEqual(record["attempts"], 1)

        self.assertTrue(self.cache_path.is_file())

        self.assertEqual(
            selector.inventory_counts(inventory),
            self.expected_counts,
        )

        self.client.get_stations.assert_called_once()

    def test_02_cache_hit(self):
        self.inventory.write(
            str(self.cache_path),
            format="STATIONXML",
        )

        inventory, record = self.discover()

        self.assertIsNotNone(inventory)

        self.assertEqual(
            record["status"],
            "CACHE_HIT",
        )

        self.assertEqual(record["attempts"], 0)

        self.client.get_stations.assert_not_called()

    def test_03_timeout_then_success(self):
        self.client.get_stations.side_effect = [
            FDSNTimeoutException(
                "Simulated timeout"
            ),
            self.inventory,
        ]

        inventory, record = self.discover()

        self.assertIsNotNone(inventory)

        self.assertEqual(
            record["status"],
            "DOWNLOADED",
        )

        self.assertEqual(record["attempts"], 2)

        self.assertEqual(
            self.client.get_stations.call_count,
            2,
        )

    def test_04_retry_exhausted(self):
        self.client.get_stations.side_effect = (
            FDSNTimeoutException(
                "Persistent simulated timeout"
            )
        )

        inventory, record = self.discover()

        self.assertIsNone(inventory)

        self.assertEqual(
            record["status"],
            "FAILED",
        )

        self.assertEqual(record["attempts"], 4)

        self.assertEqual(
            self.client.get_stations.call_count,
            4,
        )

        self.assertFalse(
            self.cache_path.exists()
        )

    def test_05_corrupted_cache_recovery(self):
        self.cache_path.write_text(
            "INVALID STATION XML",
            encoding="utf-8",
        )

        self.client.get_stations.return_value = (
            self.inventory
        )

        inventory, record = self.discover()

        self.assertIsNotNone(inventory)

        self.assertEqual(
            record["status"],
            "DOWNLOADED",
        )

        verified = read_inventory(
            str(self.cache_path),
            format="STATIONXML",
        )

        self.assertEqual(
            selector.inventory_counts(verified),
            self.expected_counts,
        )

        self.client.get_stations.assert_called_once()

    def test_06_no_data_without_retry(self):
        self.client.get_stations.side_effect = (
            FDSNNoDataException(
                "Simulated no data"
            )
        )

        inventory, record = self.discover()

        self.assertIsNone(inventory)

        self.assertEqual(
            record["status"],
            "NO_DATA",
        )

        self.assertEqual(record["attempts"], 1)

        self.client.get_stations.assert_called_once()

    def test_07_refresh_bypasses_cache(self):
        self.inventory.write(
            str(self.cache_path),
            format="STATIONXML",
        )

        self.client.get_stations.return_value = (
            self.inventory
        )

        inventory, record = self.discover(
            refresh=True
        )

        self.assertIsNotNone(inventory)

        self.assertEqual(
            record["status"],
            "DOWNLOADED",
        )

        self.client.get_stations.assert_called_once()

    def test_08_resume_disabled(self):
        self.inventory.write(
            str(self.cache_path),
            format="STATIONXML",
        )

        self.config["collection"][
            "resume_enabled"
        ] = False

        self.client.get_stations.return_value = (
            self.inventory
        )

        inventory, record = self.discover()

        self.assertIsNotNone(inventory)

        self.assertEqual(
            record["status"],
            "DOWNLOADED",
        )

        self.client.get_stations.assert_called_once()

    def test_09_query_change_invalidates_cache(self):
        changed_query = dict(self.query)

        changed_query["maxradius"] = 30

        changed_path = selector.build_cache_path(
            self.event,
            self.config,
            "geofon",
            changed_query,
        )

        self.assertNotEqual(
            self.cache_path,
            changed_path,
        )

    def test_10_provider_cache_isolation(self):
        other_query = selector.build_station_query(
            self.event,
            self.config,
            "earthscope",
        )

        other_path = selector.build_cache_path(
            self.event,
            self.config,
            "earthscope",
            other_query,
        )

        self.assertNotEqual(
            self.cache_path,
            other_path,
        )

        self.assertEqual(
            other_path.parent.name,
            "earthscope",
        )

    def test_11_service_unavailable_then_success(self):
        self.client.get_stations.side_effect = [
            FDSNServiceUnavailableException(
                "Simulated HTTP 503"
            ),
            self.inventory,
        ]

        inventory, record = self.discover()

        self.assertIsNotNone(inventory)

        self.assertEqual(
            record["status"],
            "DOWNLOADED",
        )

        self.assertEqual(record["attempts"], 2)

        self.assertEqual(
            self.client.get_stations.call_count,
            2,
        )

    def test_12_failed_refresh_preserves_cache(self):
        self.inventory.write(
            str(self.cache_path),
            format="STATIONXML",
        )

        before = self.cache_path.read_bytes()

        self.client.get_stations.side_effect = (
            FDSNTimeoutException(
                "Simulated refresh failure"
            )
        )

        inventory, record = self.discover(
            refresh=True
        )

        self.assertIsNone(inventory)

        self.assertEqual(
            record["status"],
            "FAILED",
        )

        self.assertTrue(
            self.cache_path.is_file()
        )

        self.assertEqual(
            self.cache_path.read_bytes(),
            before,
        )


    def test_13_bad_request_without_retry(self):
        self.client.get_stations.side_effect = (
            FDSNBadRequestException(
                "Simulated HTTP 400"
            )
        )

        inventory, record = self.discover()

        self.assertIsNone(inventory)
        self.assertEqual(record["status"], "FAILED")
        self.assertEqual(record["attempts"], 1)

        self.client.get_stations.assert_called_once()

    def test_14_unknown_error_without_retry(self):
        self.client.get_stations.side_effect = (
            FDSNException(
                "Unknown simulated error"
            )
        )

        inventory, record = self.discover()

        self.assertIsNone(inventory)
        self.assertEqual(record["status"], "FAILED")
        self.assertEqual(record["attempts"], 1)

        self.client.get_stations.assert_called_once()

    def test_15_http_504_then_success(self):
        self.client.get_stations.side_effect = [
            FDSNException(
                "Unknown HTTP code: 504"
            ),
            self.inventory,
        ]

        inventory, record = self.discover()

        self.assertIsNotNone(inventory)
        self.assertEqual(record["status"], "DOWNLOADED")
        self.assertEqual(record["attempts"], 2)

        self.assertEqual(
            self.client.get_stations.call_count,
            2,
        )

    def test_16_local_os_error_without_retry(self):
        self.client.get_stations.return_value = (
            self.inventory
        )

        with patch.object(
            type(self.inventory),
            "write",
            side_effect=OSError(
                "Simulated local disk error"
            ),
        ):
            inventory, record = self.discover()

        self.assertIsNone(inventory)
        self.assertEqual(record["status"], "FAILED")
        self.assertEqual(record["attempts"], 1)

        self.client.get_stations.assert_called_once()

    def test_17_rate_limit_then_success(self):
        self.client.get_stations.side_effect = [
            FDSNTooManyRequestsException(
                "Simulated HTTP 429"
            ),
            self.inventory,
        ]

        with patch.object(
            selector.time,
            "sleep",
        ) as mock_sleep:
            inventory, record = self.discover()

        self.assertIsNotNone(inventory)
        self.assertEqual(record["status"], "DOWNLOADED")
        self.assertEqual(record["attempts"], 2)

        mock_sleep.assert_any_call(30)

        self.assertEqual(
            self.client.get_stations.call_count,
            2,
        )

    
    def test_18_no_data_creates_negative_cache(self):
        self.client.get_stations.side_effect = (
            FDSNNoDataException("Simulated NO_DATA")
        )

        inventory, record = self.discover()

        self.assertIsNone(inventory)
        self.assertEqual(record["status"], "NO_DATA")

        self.assertTrue(
            negative_cache_path(
                self.cache_path
            ).is_file()
        )

    def test_19_negative_cache_prevents_request(self):
        save_negative_cache(
            self.cache_path,
            self.event["event_id"],
            "geofon",
            "Simulated NO_DATA",
            86400,
        )

        inventory, record = self.discover()

        self.assertIsNone(inventory)

        self.assertEqual(
            record["status"],
            "NO_DATA_CACHED",
        )

        self.assertEqual(record["attempts"], 0)

        self.client.get_stations.assert_not_called()

    def test_20_refresh_recovers_metadata(self):
        path = save_negative_cache(
            self.cache_path,
            self.event["event_id"],
            "geofon",
            "Simulated NO_DATA",
            86400,
        )

        self.client.get_stations.return_value = (
            self.inventory
        )

        inventory, record = self.discover(
            refresh=True
        )

        self.assertIsNotNone(inventory)

        self.assertEqual(
            record["status"],
            "DOWNLOADED",
        )

        self.assertFalse(path.exists())
        self.assertTrue(self.cache_path.is_file())

    def test_21_timeout_does_not_create_negative_cache(self):
        self.client.get_stations.side_effect = (
            FDSNTimeoutException(
                "Simulated timeout"
            )
        )

        inventory, record = self.discover()

        self.assertIsNone(inventory)
        self.assertEqual(record["status"], "FAILED")

        self.assertFalse(
            negative_cache_path(
                self.cache_path
            ).exists()
        )

    def test_22_negative_cache_disabled(self):
        self.config["collection"][
            "negative_cache_enabled"
        ] = False

        self.client.get_stations.side_effect = (
            FDSNNoDataException("Simulated NO_DATA")
        )

        inventory, record = self.discover()

        self.assertIsNone(inventory)
        self.assertEqual(record["status"], "NO_DATA")

        self.assertFalse(
            negative_cache_path(
                self.cache_path
            ).exists()
        )

    def test_23_no_data_replaces_positive_cache(self):
        self.inventory.write(
            str(self.cache_path),
            format="STATIONXML",
        )

        self.client.get_stations.side_effect = (
            FDSNNoDataException("Simulated NO_DATA")
        )

        inventory, record = self.discover(
            refresh=True
        )

        self.assertIsNone(inventory)
        self.assertEqual(record["status"], "NO_DATA")

        self.assertFalse(self.cache_path.exists())

        self.assertTrue(
            negative_cache_path(
                self.cache_path
            ).is_file()
        )

    def test_24_failed_refresh_preserves_negative_cache(self):
        path = save_negative_cache(
            self.cache_path,
            self.event["event_id"],
            "geofon",
            "Simulated NO_DATA",
            86400,
        )

        before = path.read_bytes()

        self.client.get_stations.side_effect = (
            FDSNTimeoutException("Simulated timeout")
        )

        inventory, record = self.discover(
            refresh=True
        )

        self.assertIsNone(inventory)
        self.assertEqual(record["status"], "FAILED")

        self.assertEqual(
            path.read_bytes(),
            before,
        )


    def test_25_low_disk_prevents_request(self):
        self.mock_disk_guard.side_effect = (
            InsufficientDiskSpaceError(
                "Simulated low disk space"
            )
        )

        inventory, record = self.discover()

        self.assertIsNone(inventory)

        self.assertEqual(
            record["status"],
            "DISK_SPACE_LOW",
        )

        self.assertEqual(record["attempts"], 0)

        self.client.get_stations.assert_not_called()

        self.assertFalse(
            self.cache_path.exists()
        )

    def test_26_low_disk_before_write(self):
        self.client.get_stations.return_value = (
            self.inventory
        )

        self.mock_disk_guard.side_effect = [
            None,
            InsufficientDiskSpaceError(
                "Insufficient space before XML write"
            ),
        ]

        inventory, record = self.discover()

        self.assertIsNone(inventory)

        self.assertEqual(
            record["status"],
            "DISK_SPACE_LOW",
        )

        self.assertEqual(record["attempts"], 1)

        self.client.get_stations.assert_called_once()

        self.assertFalse(
            self.cache_path.exists()
        )

        self.assertFalse(
            self.cache_path.with_suffix(
                ".xml.tmp"
            ).exists()
        )

    def test_27_cache_hit_allowed_on_low_disk(self):
        self.inventory.write(
            str(self.cache_path),
            format="STATIONXML",
        )

        self.mock_disk_guard.side_effect = (
            InsufficientDiskSpaceError(
                "Simulated low disk space"
            )
        )

        inventory, record = self.discover()

        self.assertIsNotNone(inventory)

        self.assertEqual(
            record["status"],
            "CACHE_HIT",
        )

        self.assertEqual(record["attempts"], 0)

        self.client.get_stations.assert_not_called()

        self.mock_disk_guard.assert_not_called()

    def test_28_negative_cache_allowed_on_low_disk(self):
        save_negative_cache(
            self.cache_path,
            self.event["event_id"],
            "geofon",
            "Simulated NO_DATA",
            86400,
        )

        self.mock_disk_guard.side_effect = (
            InsufficientDiskSpaceError(
                "Simulated low disk space"
            )
        )

        inventory, record = self.discover()

        self.assertIsNone(inventory)

        self.assertEqual(
            record["status"],
            "NO_DATA_CACHED",
        )

        self.assertEqual(record["attempts"], 0)

        self.client.get_stations.assert_not_called()

        self.mock_disk_guard.assert_not_called()

    def test_29_low_disk_preserves_positive_cache(self):
        self.inventory.write(
            str(self.cache_path),
            format="STATIONXML",
        )

        before = self.cache_path.read_bytes()

        self.mock_disk_guard.side_effect = (
            InsufficientDiskSpaceError(
                "Simulated low disk space"
            )
        )

        inventory, record = self.discover(
            refresh=True
        )

        self.assertIsNone(inventory)

        self.assertEqual(
            record["status"],
            "DISK_SPACE_LOW",
        )

        self.assertEqual(
            self.cache_path.read_bytes(),
            before,
        )

        self.client.get_stations.assert_not_called()

    def test_30_low_disk_does_not_create_negative_cache(self):
        self.client.get_stations.side_effect = (
            FDSNNoDataException(
                "Simulated NO_DATA"
            )
        )

        self.mock_disk_guard.side_effect = [
            None,
            InsufficientDiskSpaceError(
                "Insufficient space for negative cache"
            ),
        ]

        inventory, record = self.discover()

        self.assertIsNone(inventory)

        self.assertEqual(
            record["status"],
            "DISK_SPACE_LOW",
        )

        self.assertFalse(
            negative_cache_path(
                self.cache_path
            ).exists()
        )

        self.client.get_stations.assert_called_once()



if __name__ == "__main__":
    unittest.main(verbosity=2)
