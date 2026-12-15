
import sys
import unittest

from pathlib import Path
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np

from obspy import Trace, UTCDateTime


PROJECT_ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(PROJECT_ROOT))

from data_provider.geofon_live_producer import (
    GEOFONLiveProducer,
    LiveProducerStop,
    evaluate_session_integrity,
    print_session_summary
)


class TestGEOFONSessionSummary(unittest.TestCase):

    def setUp(self):

        mock_producer = MagicMock()

        mock_producer.partitions_for.return_value = {
            0, 1, 2
        }

        def mock_send(topic, key=None, value=None):

            future = MagicMock()

            future.get.return_value = SimpleNamespace(
                topic=topic,
                partition=0,
                offset=mock_producer.send.call_count - 1
            )

            return future

        mock_producer.send.side_effect = mock_send

        patcher = patch(
            "data_provider.geofon_kafka_publisher.KafkaProducer",
            return_value=mock_producer
        )

        patcher.start()

        self.addCleanup(patcher.stop)

        self.producer = GEOFONLiveProducer(
            max_windows=2
        )

        self.addCleanup(
            self.producer.publisher.close
        )

        self.producer.connect_publisher()

        trace = Trace(
            data=np.arange(650, dtype=np.int32),
            header={
                "network": "GE",
                "station": "MORC",
                "location": "",
                "channel": "BHZ",
                "sampling_rate": 20.0,
                "starttime": UTCDateTime()
            }
        )

        with self.assertRaises(LiveProducerStop):

            self.producer.on_data(trace)

        self.producer.stop_reason = (
            "max_windows_reached"
        )

        self.producer.publisher.close()

        self.stats = (
            self.producer.get_producer_statistics()
        )


    def test_01_valid_session(self):

        result = evaluate_session_integrity(
            self.stats
        )

        self.assertTrue(
            result["integrity_passed"]
        )

        self.assertEqual(
            result["passed_checks"],
            result["total_checks"]
        )

        self.assertEqual(
            result["unconfirmed_samples"], 0
        )

        self.assertEqual(
            result["unconfirmed_windows"], 0
        )


    def test_02_input_sample_mismatch(self):

        stats = deepcopy(self.stats)

        stats["waveform_buffer"]["received_samples"] += 1

        result = evaluate_session_integrity(stats)

        self.assertFalse(result["integrity_passed"])

        self.assertFalse(
            result["checks"]["input_sample_balance"]
        )


    def test_03_unconfirmed_data(self):

        stats = deepcopy(self.stats)

        stats["published_samples"] -= 200

        stats["kafka_publisher"]["successful_messages"] -= 1

        result = evaluate_session_integrity(stats)

        self.assertFalse(result["integrity_passed"])

        self.assertEqual(
            result["unconfirmed_samples"], 200
        )

        self.assertEqual(
            result["unconfirmed_windows"], 1
        )


    def test_04_kafka_message_mismatch(self):

        stats = deepcopy(self.stats)

        stats["kafka_publisher"]["attempted_messages"] += 1

        result = evaluate_session_integrity(stats)

        self.assertFalse(
            result["checks"]["kafka_message_balance"]
        )


    def test_05_partition_mismatch(self):

        stats = deepcopy(self.stats)

        stats["kafka_publisher"]["partition_distribution"] = {
            0: 1
        }

        result = evaluate_session_integrity(stats)

        self.assertFalse(
            result["checks"]["partition_distribution_balance"]
        )


    def test_06_publisher_faulted(self):

        stats = deepcopy(self.stats)

        stats["kafka_publisher"]["faulted"] = True

        result = evaluate_session_integrity(stats)

        self.assertFalse(
            result["checks"]["publisher_healthy"]
        )


    def test_07_publisher_not_closed(self):

        stats = deepcopy(self.stats)

        stats["kafka_publisher"]["closed"] = False

        result = evaluate_session_integrity(stats)

        self.assertFalse(
            result["checks"]["publisher_closed"]
        )


    def test_08_max_windows_not_reached(self):

        stats = deepcopy(self.stats)

        stats["max_windows"] = 10

        result = evaluate_session_integrity(stats)

        self.assertFalse(
            result["checks"]["max_windows_target_reached"]
        )


    def test_09_seedlink_error(self):

        stats = deepcopy(self.stats)

        stats["seedlink"]["seedlink_errors"] = 1

        result = evaluate_session_integrity(stats)

        self.assertFalse(
            result["checks"]["no_seedlink_errors"]
        )


    def test_10_session_summary(self):

        result = evaluate_session_integrity(
            self.stats
        )

        self.assertTrue(
            result["integrity_passed"]
        )

        print_session_summary(
            stats=self.stats,
            integrity=result,
            exit_code=0,
            session_duration=1.0
        )


if __name__ == "__main__":

    suite = unittest.defaultTestLoader.loadTestsFromTestCase(
        TestGEOFONSessionSummary
    )

    result = unittest.TextTestRunner(
        verbosity=2
    ).run(suite)

    print("\n" + "=" * 60)

    print("FINAL TEST SUMMARY")

    print("=" * 60)

    print("Total tests:", result.testsRun)

    print("Failures:", len(result.failures))

    print("Errors:", len(result.errors))

    print("Skipped:", len(result.skipped))

    print(
        "FINAL RESULT:",
        "PASS" if result.wasSuccessful() else "FAIL"
    )

    sys.exit(
        0 if result.wasSuccessful() else 1
    )
