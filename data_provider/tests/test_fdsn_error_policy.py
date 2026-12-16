
import sys
import unittest

from pathlib import Path

from obspy.clients.fdsn import header
from obspy.clients.fdsn.client import raise_on_error


sys.path.insert(
    0,
    str(Path(__file__).resolve().parent.parent),
)

from fdsn_error_policy import (
    classify_fdsn_error,
    should_retry,
    calculate_retry_delay,
)


class TestFDSNErrorPolicy(unittest.TestCase):

    def test_01_http_error_classification(self):
        cases = {
            204: "NO_DATA",
            400: "NON_RETRYABLE",
            401: "NON_RETRYABLE",
            403: "NON_RETRYABLE",
            404: "NON_RETRYABLE",
            413: "NON_RETRYABLE",
            414: "NON_RETRYABLE",
            429: "RETRYABLE",
            500: "RETRYABLE",
            501: "NON_RETRYABLE",
            502: "RETRYABLE",
            503: "RETRYABLE",
            504: "RETRYABLE",
        }

        for code, expected in cases.items():
            with self.subTest(http_code=code):
                with self.assertRaises(Exception) as ctx:
                    raise_on_error(
                        code,
                        b"Simulated server response",
                    )

                self.assertEqual(
                    classify_fdsn_error(ctx.exception),
                    expected,
                )

    def test_02_timeout(self):
        self.assertTrue(
            should_retry(
                header.FDSNTimeoutException("Timeout")
            )
        )

    def test_03_connection_error(self):
        self.assertTrue(
            should_retry(ConnectionError("Disconnected"))
        )

    def test_04_local_os_error(self):
        self.assertFalse(
            should_retry(OSError("Disk error"))
        )

    def test_05_unknown_fdsn_error(self):
        self.assertFalse(
            should_retry(
                header.FDSNException("Unknown error")
            )
        )

    def test_06_exponential_backoff(self):
        exc = header.FDSNTimeoutException("Timeout")

        delays = [
            calculate_retry_delay(i, 5, exc)
            for i in [1, 2, 3]
        ]

        self.assertEqual(delays, [5, 10, 20])

    def test_07_rate_limit_backoff(self):
        exc = header.FDSNTooManyRequestsException(
            "Rate limited"
        )

        delays = [
            calculate_retry_delay(i, 5, exc)
            for i in [1, 2, 3]
        ]

        self.assertEqual(delays, [30, 30, 30])

    def test_08_invalid_attempt(self):
        with self.assertRaises(ValueError):
            calculate_retry_delay(
                0,
                5,
                TimeoutError(),
            )

    def test_09_invalid_base_delay(self):
        with self.assertRaises(ValueError):
            calculate_retry_delay(
                1,
                -5,
                TimeoutError(),
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)
