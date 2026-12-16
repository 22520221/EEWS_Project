
import shutil
import sys
import tempfile
import unittest

from pathlib import Path
from unittest.mock import patch


sys.path.insert(
    0,
    str(Path(__file__).resolve().parent.parent),
)


from disk_space_guard import (
    GIB,
    InsufficientDiskSpaceError,
    get_disk_usage,
    check_disk_space,
    ensure_disk_space,
)


class TestDiskSpaceGuard(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()

        self.addCleanup(
            self.temp_dir.cleanup
        )

        self.path = Path(self.temp_dir.name)

    def mock_usage(self, free_bytes):
        return patch(
            "disk_space_guard.get_disk_usage",
            return_value=shutil._ntuple_diskusage(
                100 * GIB,
                100 * GIB - free_bytes,
                free_bytes,
            ),
        )

    def test_01_sufficient_disk_space(self):
        with self.mock_usage(20 * GIB):
            result = check_disk_space(
                self.path,
                10,
            )

        self.assertTrue(result["allowed"])

    def test_02_insufficient_disk_space(self):
        with self.mock_usage(5 * GIB):
            result = check_disk_space(
                self.path,
                10,
            )

        self.assertFalse(result["allowed"])

    def test_03_exact_reserve_boundary(self):
        with self.mock_usage(10 * GIB):
            result = check_disk_space(
                self.path,
                10,
            )

        self.assertTrue(result["allowed"])

        self.assertEqual(
            result["available_bytes"],
            0,
        )

    def test_04_required_bytes_allowed(self):
        with self.mock_usage(10 * GIB + 1024):
            result = check_disk_space(
                self.path,
                10,
                required_bytes=1024,
            )

        self.assertTrue(result["allowed"])

    def test_05_required_bytes_denied(self):
        with self.mock_usage(10 * GIB + 1023):
            result = check_disk_space(
                self.path,
                10,
                required_bytes=1024,
            )

        self.assertFalse(result["allowed"])

    def test_06_raise_insufficient_space(self):
        with self.mock_usage(5 * GIB):
            with self.assertRaises(
                InsufficientDiskSpaceError
            ):
                ensure_disk_space(
                    self.path,
                    10,
                )

    def test_07_ensure_success(self):
        with self.mock_usage(20 * GIB):
            result = ensure_disk_space(
                self.path,
                10,
            )

        self.assertTrue(result["allowed"])

    def test_08_invalid_reserve(self):
        for value in [-1, float("nan"), float("inf")]:
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    check_disk_space(
                        self.path,
                        value,
                    )

    def test_09_invalid_required_bytes(self):
        for value in [-1, 1.5, True]:
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    check_disk_space(
                        self.path,
                        10,
                        required_bytes=value,
                    )

    def test_10_nonexistent_path(self):
        missing_path = (
            self.path
            / "not_created"
            / "metadata.xml"
        )

        with patch(
            "disk_space_guard.shutil.disk_usage"
        ) as mock_disk_usage:

            get_disk_usage(missing_path)

            mock_disk_usage.assert_called_once_with(
                self.path.resolve()
            )

    def test_11_zero_available_above_reserve(self):
        with self.mock_usage(5 * GIB):
            result = check_disk_space(
                self.path,
                10,
            )

        self.assertEqual(
            result["available_bytes"],
            0,
        )

    def test_12_real_disk_usage(self):
        result = check_disk_space(
            self.path,
            0,
        )

        self.assertGreater(
            result["total_bytes"],
            0,
        )

        self.assertGreaterEqual(
            result["free_bytes"],
            0,
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
