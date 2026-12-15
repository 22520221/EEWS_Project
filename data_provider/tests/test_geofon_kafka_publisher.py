import json
import sys
import unittest

from pathlib import Path
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import patch, MagicMock

import numpy as np

from obspy import UTCDateTime
from kafka.errors import KafkaTimeoutError


# ==========================================
# PROJECT CONFIGURATION
# ==========================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(PROJECT_ROOT))

from data_provider.waveform_buffer import WaveformBuffer

from data_provider.geofon_message_builder import (
    GEOFONMessageBuilder
)

from data_provider.geofon_kafka_publisher import (
    GEOFONKafkaPublisher
)


MOCK_TARGET = (
    "data_provider.geofon_kafka_publisher.KafkaProducer"
)

TEST_TOPIC = "seismic_raw_geofon_test"


# ==========================================
# TEST CLASS
# ==========================================

class TestGEOFONKafkaPublisher(unittest.TestCase):

    def setUp(self):

        # Mock KafkaProducer for every test

        self.patcher = patch(MOCK_TARGET)

        self.mock_producer_class = self.patcher.start()

        self.addCleanup(self.patcher.stop)

        self.mock_producer = (
            self.mock_producer_class.return_value
        )

        self.mock_producer.partitions_for.return_value = {
            0, 1, 2
        }

        self.publisher = GEOFONKafkaPublisher()

        self.addCleanup(self.publisher.close)

        # Generate a valid waveform window

        buffer = WaveformBuffer(20, 10)

        samples = np.arange(
            -100,
            100,
            dtype=np.int32
        )

        window = buffer.append(
            samples,
            UTCDateTime("2026-12-15T12:00:00Z")
        )[0]

        # Generate a valid GEOFON message

        self.builder = GEOFONMessageBuilder()

        self.message = self.builder.build(
            window=window,
            network="GE",
            station="MORC",
            location="",
            channel="BHZ"
        )

    # ======================================
    # HELPER: MOCK KAFKA ACK
    # ======================================

    def create_ack(self, partition=0, offset=33):

        future = MagicMock()

        future.get.return_value = SimpleNamespace(
            topic=TEST_TOPIC,
            partition=partition,
            offset=offset
        )

        return future

    # ======================================
    # HELPER: STATISTICS BALANCE
    # ======================================

    def assert_statistics_balance(self):

        stats = self.publisher.get_statistics()

        self.assertEqual(
            stats["attempted_messages"],
            stats["successful_messages"]
            + stats["failed_messages"]
        )

    # ======================================
    # TC01: INITIALIZATION
    # ======================================

    def test_01_initialization(self):

        stats = self.publisher.get_statistics()

        self.assertEqual(
            stats["topic"],
            TEST_TOPIC
        )

        self.assertEqual(
            stats["attempted_messages"],
            0
        )

        self.assertEqual(
            stats["successful_messages"],
            0
        )

        self.assertEqual(
            stats["failed_messages"],
            0
        )

        self.assertEqual(
            stats["average_ack_time_ms"],
            0.0
        )

        self.assertEqual(
            stats["max_ack_time_ms"],
            0.0
        )

        self.assertEqual(
            stats["partition_distribution"],
            {}
        )

        self.assertEqual(
            stats["last_offsets"],
            {}
        )

        self.assertFalse(stats["faulted"])

        self.assertFalse(stats["closed"])

        self.assertIsNone(self.publisher.producer)

        self.mock_producer_class.assert_not_called()

        self.assert_statistics_balance()

    # ======================================
    # TC02: PARTITION KEY
    # ======================================

    def test_02_partition_key(self):

        key = self.publisher.build_message_key(
            self.message
        )

        self.assertEqual(
            key,
            "GE.MORC..BHZ"
        )

        invalid = deepcopy(self.message)

        invalid["network"] = ""

        with self.assertRaises(ValueError):

            self.publisher.build_message_key(
                invalid
            )

    # ======================================
    # TC03: JSON SERIALIZATION
    # ======================================

    def test_03_json_serialization(self):

        key_bytes, value_bytes = (
            self.publisher.serialize_message(
                self.message
            )
        )

        self.assertIsInstance(
            key_bytes,
            bytes
        )

        self.assertIsInstance(
            value_bytes,
            bytes
        )

        self.assertEqual(
            key_bytes.decode("utf-8"),
            "GE.MORC..BHZ"
        )

        decoded = json.loads(
            value_bytes.decode("utf-8")
        )

        self.assertEqual(
            decoded,
            self.message
        )

        self.assertEqual(
            decoded["sample_count"],
            200
        )

    # ======================================
    # TC04: INVALID MESSAGE
    # ======================================

    def test_04_invalid_message(self):

        self.publisher.connect()

        invalid_values = [

            ("event_type", "invalid"),

            ("data_source", "simulation"),

            ("ingestion_mode", "invalid"),

            ("event_id", ""),

            ("network", None),

            ("station", ""),

            ("location", None),

            ("channel", ""),

            ("amplitude", float("nan"))
        ]

        for field, value in invalid_values:

            with self.subTest(field=field):

                invalid = deepcopy(self.message)

                invalid[field] = value

                with self.assertRaises(ValueError):

                    self.publisher.publish(
                        invalid
                    )

        with self.assertRaises(ValueError):

            self.publisher.publish(None)

        stats = self.publisher.get_statistics()

        self.assertEqual(
            stats["attempted_messages"],
            10
        )

        self.assertEqual(
            stats["failed_messages"],
            10
        )

        self.assertEqual(
            stats["successful_messages"],
            0
        )

        self.assertFalse(stats["faulted"])

        self.mock_producer.send.assert_not_called()

        self.assert_statistics_balance()

    # ======================================
    # TC05: IDEMPOTENCE CONFIGURATION
    # ======================================

    def test_05_idempotence_configuration(self):

        self.publisher.connect()

        config = (
            self.mock_producer_class
            .call_args.kwargs
        )

        self.assertEqual(
            config["bootstrap_servers"],
            "localhost:9092"
        )

        self.assertTrue(
            config["enable_idempotence"]
        )

        self.assertEqual(
            config["acks"],
            "all"
        )

        self.assertEqual(
            config["max_in_flight_requests_per_connection"],
            1
        )

        self.assertEqual(
            config["delivery_timeout_ms"],
            60000
        )

        self.assertEqual(
            config["request_timeout_ms"],
            30000
        )

        self.assertFalse(
            config["allow_auto_create_topics"]
        )

        self.assertIsNone(
            config["key_serializer"]
        )

        self.assertIsNone(
            config["value_serializer"]
        )

        self.mock_producer.partitions_for.assert_called_once_with(
            TEST_TOPIC
        )

        # Calling connect twice must not
        # create another KafkaProducer.

        self.publisher.connect()

        self.mock_producer_class.assert_called_once()

    # ======================================
    # TC06: PUBLISH BEFORE CONNECT
    # ======================================

    def test_06_publish_before_connect(self):

        with self.assertRaises(RuntimeError):

            self.publisher.publish(
                self.message
            )

        stats = self.publisher.get_statistics()

        self.assertEqual(
            stats["attempted_messages"],
            0
        )

        self.mock_producer.send.assert_not_called()

    # ======================================
    # TC07: SUCCESSFUL ACK
    # ======================================

    def test_07_successful_ack(self):

        self.publisher.connect()

        future = self.create_ack(
            partition=0,
            offset=33
        )

        self.mock_producer.send.return_value = (
            future
        )

        result = self.publisher.publish(
            self.message
        )

        self.assertEqual(
            result["event_id"],
            self.message["event_id"]
        )

        self.assertEqual(
            result["topic"],
            TEST_TOPIC
        )

        self.assertEqual(
            result["partition"],
            0
        )

        self.assertEqual(
            result["offset"],
            33
        )

        self.assertGreaterEqual(
            result["ack_time_ms"],
            0
        )

        future.get.assert_called_once_with(
            timeout=70
        )

        args, kwargs = (
            self.mock_producer.send.call_args
        )

        self.assertEqual(
            args[0],
            TEST_TOPIC
        )

        self.assertEqual(
            kwargs["key"],
            b"GE.MORC..BHZ"
        )

        self.assertEqual(
            json.loads(
                kwargs["value"].decode("utf-8")
            ),
            self.message
        )

        stats = self.publisher.get_statistics()

        self.assertEqual(
            stats["successful_messages"],
            1
        )

        self.assertEqual(
            stats["failed_messages"],
            0
        )

        self.assert_statistics_balance()

    # ======================================
    # TC08: MULTIPLE MESSAGES
    # ======================================

    def test_08_multiple_messages(self):

        self.publisher.connect()

        self.mock_producer.send.side_effect = [

            self.create_ack(0, 33),

            self.create_ack(0, 34),

            self.create_ack(0, 35),

            self.create_ack(0, 36),

            self.create_ack(0, 37)
        ]

        for sequence in range(1, 6):

            message = deepcopy(self.message)

            message["sequence"] = sequence

            message["event_id"] = (
                f"{message['run_id']}-"
                f"{sequence:06d}"
            )

            self.publisher.publish(message)

        stats = self.publisher.get_statistics()

        self.assertEqual(
            stats["attempted_messages"],
            5
        )

        self.assertEqual(
            stats["successful_messages"],
            5
        )

        self.assertEqual(
            stats["failed_messages"],
            0
        )

        self.assertEqual(
            stats["partition_distribution"],
            {0: 5}
        )

        self.assertEqual(
            stats["last_offsets"],
            {0: 37}
        )

        self.assertGreaterEqual(
            stats["max_ack_time_ms"],
            stats["average_ack_time_ms"]
        )

        self.assertEqual(
            self.mock_producer.send.call_count,
            5
        )

        self.assert_statistics_balance()

    # ======================================
    # TC09: PARTITION STATISTICS
    # ======================================

    def test_09_partition_statistics(self):

        self.publisher.connect()

        self.mock_producer.send.side_effect = [

            self.create_ack(0, 33),

            self.create_ack(1, 0),

            self.create_ack(2, 0),

            self.create_ack(0, 34)
        ]

        for sequence, station in enumerate(
            ["MORC", "TEST1", "TEST2", "MORC"],
            start=1
        ):

            message = deepcopy(self.message)

            message["station"] = station

            message["station_id"] = (
                f"GE.{station}"
            )

            message["sequence"] = sequence

            message["event_id"] = (
                f"{message['run_id']}-"
                f"{sequence:06d}"
            )

            self.publisher.publish(message)

        stats = self.publisher.get_statistics()

        self.assertEqual(
            stats["partition_distribution"],
            {0: 2, 1: 1, 2: 1}
        )

        self.assertEqual(
            stats["last_offsets"],
            {0: 34, 1: 0, 2: 0}
        )

        self.assert_statistics_balance()

    # ======================================
    # TC10: KAFKA SEND ERROR
    # ======================================

    def test_10_kafka_send_error(self):

        self.publisher.connect()

        self.mock_producer.send.side_effect = (
            RuntimeError("Simulated Kafka send error")
        )

        with self.assertRaises(RuntimeError):

            self.publisher.publish(
                self.message
            )

        stats = self.publisher.get_statistics()

        self.assertEqual(
            stats["attempted_messages"],
            1
        )

        self.assertEqual(
            stats["failed_messages"],
            1
        )

        self.assertEqual(
            stats["successful_messages"],
            0
        )

        self.assertTrue(stats["faulted"])

        # No additional send after fault

        with self.assertRaises(RuntimeError):

            self.publisher.publish(
                self.message
            )

        self.mock_producer.send.assert_called_once()

        self.assert_statistics_balance()

    # ======================================
    # TC11: ACK TIMEOUT
    # ======================================

    def test_11_ack_timeout(self):

        self.publisher.connect()

        future = MagicMock()

        future.get.side_effect = KafkaTimeoutError(
            "Simulated ACK timeout"
        )

        self.mock_producer.send.return_value = (
            future
        )

        with self.assertRaises(KafkaTimeoutError):

            self.publisher.publish(
                self.message
            )

        stats = self.publisher.get_statistics()

        self.assertEqual(
            stats["attempted_messages"],
            1
        )

        self.assertEqual(
            stats["failed_messages"],
            1
        )

        self.assertEqual(
            stats["successful_messages"],
            0
        )

        self.assertTrue(stats["faulted"])

        with self.assertRaises(RuntimeError):

            self.publisher.publish(
                self.message
            )

        self.mock_producer.send.assert_called_once()

        self.assert_statistics_balance()

    # ======================================
    # TC12: GRACEFUL SHUTDOWN
    # ======================================

    def test_12_graceful_shutdown(self):

        self.publisher.connect()

        self.publisher.close()

        self.mock_producer.flush.assert_called_once_with(
            timeout=70
        )

        self.mock_producer.close.assert_called_once_with(
            timeout=10
        )

        self.assertTrue(
            self.publisher.closed
        )

        self.assertIsNone(
            self.publisher.producer
        )

        # Repeated close must be safe

        self.publisher.close()

        self.mock_producer.flush.assert_called_once()

        self.mock_producer.close.assert_called_once()

    # ======================================
    # TC13: CONTEXT MANAGER
    # ======================================

    def test_13_context_manager(self):

        self.mock_producer.send.return_value = (
            self.create_ack(0, 33)
        )

        with self.publisher as publisher:

            self.assertIs(
                publisher,
                self.publisher
            )

            result = publisher.publish(
                self.message
            )

            self.assertEqual(
                result["offset"],
                33
            )

            self.assertFalse(
                publisher.closed
            )

        self.assertTrue(
            self.publisher.closed
        )

        self.mock_producer.flush.assert_called_once()

        self.mock_producer.close.assert_called_once()

        self.assert_statistics_balance()

    # ======================================
    # TC14: PUBLISH AFTER CLOSE
    # ======================================

    def test_14_publish_after_close(self):

        self.publisher.connect()

        self.publisher.close()

        with self.assertRaises(RuntimeError):

            self.publisher.publish(
                self.message
            )

        with self.assertRaises(RuntimeError):

            self.publisher.connect()

        self.mock_producer.send.assert_not_called()

        stats = self.publisher.get_statistics()

        self.assertTrue(stats["closed"])

        self.assertEqual(
            stats["attempted_messages"],
            0
        )


# ==========================================
# TEST RUNNER
# ==========================================

if __name__ == "__main__":

    print("=" * 60)

    print("GEOFON KAFKA PUBLISHER UNIT TEST")

    print("=" * 60)

    suite = (
        unittest.defaultTestLoader
        .loadTestsFromTestCase(
            TestGEOFONKafkaPublisher
        )
    )

    runner = unittest.TextTestRunner(
        verbosity=2,
        stream=sys.stdout
    )

    result = runner.run(suite)

    print("\n--- FINAL SUMMARY ---")

    print("Total tests:", result.testsRun)

    print("Failures:", len(result.failures))

    print("Errors:", len(result.errors))

    passed = (
        result.wasSuccessful()
        and result.testsRun == 14
    )

    print(
        "\nFINAL RESULT:",
        "PASS" if passed else "FAIL"
    )

    sys.exit(0 if passed else 1)
