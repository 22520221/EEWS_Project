import io
import sys
import unittest

from pathlib import Path
from contextlib import redirect_stdout, redirect_stderr
from types import SimpleNamespace
from unittest.mock import patch, MagicMock

import numpy as np

from obspy import Trace, UTCDateTime


# ==========================================
# PROJECT IMPORTS
# ==========================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(PROJECT_ROOT))

from data_provider.geofon_live_producer import (
    GEOFONLiveProducer,
    main
)


# ==========================================
# CLI INTEGRATION TEST
# ==========================================

class TestGEOFONLiveCLI(unittest.TestCase):

    def setUp(self):

        self.sent_records = []

        self.output = io.StringIO()

        self.mock_kafka = MagicMock()

        self.mock_kafka.partitions_for.return_value = {
            0, 1, 2
        }

        self.mock_kafka.send.side_effect = (
            self.mock_send
        )

        # Mock Kafka connection

        kafka_patcher = patch(
            "data_provider.geofon_kafka_publisher.KafkaProducer",
            return_value=self.mock_kafka
        )

        self.kafka_constructor = kafka_patcher.start()

        self.addCleanup(kafka_patcher.stop)

        # Mock SeedLink connection

        connection_patcher = patch.object(
            GEOFONLiveProducer,
            "connect_stream"
        )

        self.seedlink_connection = (
            connection_patcher.start()
        )

        self.addCleanup(connection_patcher.stop)

        # Mock SeedLink resource cleanup

        close_patcher = patch.object(
            GEOFONLiveProducer,
            "close"
        )

        self.seedlink_close = close_patcher.start()

        self.addCleanup(close_patcher.stop)


    # ======================================
    # MOCK KAFKA SEND
    # ======================================

    def mock_send(
        self,
        topic,
        key=None,
        value=None,
        **kwargs
    ):

        offset = len(self.sent_records)

        self.sent_records.append({

            "topic": topic,

            "key": key,

            "value": value,

            "partition": 0,

            "offset": offset
        })

        future = MagicMock()

        future.get.return_value = SimpleNamespace(

            topic=topic,

            partition=0,

            offset=offset
        )

        return future


    # ======================================
    # CREATE SYNTHETIC TRACE
    # ======================================

    def create_trace(self, sample_count=650):

        return Trace(

            data=np.arange(
                sample_count,
                dtype=np.int32
            ),

            header={

                "network": "GE",

                "station": "MORC",

                "location": "",

                "channel": "BHZ",

                "sampling_rate": 20.0,

                "starttime": UTCDateTime() - 60
            }
        )


    # ======================================
    # RUN CLI WITH MOCK STREAMING
    # ======================================

    def execute_cli(
        self,
        streaming_action,
        arguments=None
    ):

        if arguments is None:

            arguments = [
                "--max-windows", "2"
            ]

        with patch.object(

            GEOFONLiveProducer,

            "run",

            autospec=True,

            side_effect=streaming_action

        ):

            with redirect_stdout(self.output):

                with redirect_stderr(self.output):

                    exit_code = main(arguments)

        return exit_code, self.output.getvalue()


    # ======================================
    # DEFAULT SUCCESSFUL STREAM
    # ======================================

    def successful_stream(self, producer):

        producer.on_data(
            self.create_trace(650)
        )


    # ======================================
    # TC01: MAX WINDOWS SUCCESS
    # ======================================

    def test_01_max_windows_success(self):

        exit_code, output = self.execute_cli(
            self.successful_stream
        )

        self.assertEqual(exit_code, 0)

        self.assertEqual(
            len(self.sent_records), 2
        )

        self.assertIn(
            "max_windows_reached", output
        )

        self.assertIn(
            "Integrity result: PASS", output
        )

        self.assertIn(
            "FINAL RESULT: PASS", output
        )

        self.seedlink_close.assert_called_once()

        self.mock_kafka.close.assert_called_once()


    # ======================================
    # TC02: INITIALIZATION ERROR
    # ======================================

    def test_02_initialization_error(self):

        with patch(

            "data_provider.geofon_live_producer.GEOFONLiveProducer",

            side_effect=RuntimeError(
                "Simulated initialization error"
            )

        ):

            with redirect_stdout(self.output):

                exit_code = main([
                    "--max-windows", "2"
                ])

        output = self.output.getvalue()

        self.assertEqual(exit_code, 1)

        self.assertIn(
            "initialization_error", output
        )

        self.assertIn(
            "FINAL RESULT: FAIL", output
        )

        self.assertEqual(
            len(self.sent_records), 0
        )

        self.kafka_constructor.assert_not_called()

        self.seedlink_connection.assert_not_called()


    # ======================================
    # TC03: KAFKA CONNECTION ERROR
    # ======================================

    def test_03_kafka_connection_error(self):

        self.kafka_constructor.side_effect = (
            RuntimeError(
                "Simulated Kafka connection error"
            )
        )

        exit_code, output = self.execute_cli(
            self.successful_stream
        )

        self.assertEqual(exit_code, 1)

        self.assertIn(
            "kafka_connection_error", output
        )

        self.assertIn(
            "FINAL RESULT: FAIL", output
        )

        self.seedlink_connection.assert_not_called()

        self.seedlink_close.assert_called_once()

        self.assertEqual(
            len(self.sent_records), 0
        )


    # ======================================
    # TC04: SEEDLINK CONNECTION ERROR
    # ======================================

    def test_04_seedlink_connection_error(self):

        self.seedlink_connection.side_effect = (
            RuntimeError(
                "Simulated SeedLink connection error"
            )
        )

        exit_code, output = self.execute_cli(
            self.successful_stream
        )

        self.assertEqual(exit_code, 1)

        self.assertIn(
            "seedlink_connection_error", output
        )

        self.assertIn(
            "FINAL RESULT: FAIL", output
        )

        self.seedlink_close.assert_called_once()

        self.mock_kafka.close.assert_called_once()

        self.assertEqual(
            len(self.sent_records), 0
        )


    # ======================================
    # TC05: STREAMING ERROR
    # ======================================

    def test_05_streaming_error(self):

        def streaming_action(producer):

            raise RuntimeError(
                "Simulated streaming error"
            )

        exit_code, output = self.execute_cli(
            streaming_action
        )

        self.assertEqual(exit_code, 1)

        self.assertIn(
            "streaming_error", output
        )

        self.assertIn(
            "FINAL RESULT: FAIL", output
        )

        self.seedlink_close.assert_called_once()

        self.mock_kafka.close.assert_called_once()


    # ======================================
    # TC06: UNEXPECTED SEEDLINK TERMINATION
    # ======================================

    def test_06_seedlink_termination(self):

        def streaming_action(producer):

            producer.on_data(
                self.create_trace(200)
            )

            producer.on_terminate()

        exit_code, output = self.execute_cli(
            streaming_action
        )

        self.assertEqual(exit_code, 1)

        self.assertEqual(
            len(self.sent_records), 1
        )

        self.assertIn(
            "seedlink_terminated", output
        )

        self.assertIn(
            "FINAL RESULT: FAIL", output
        )


    # ======================================
    # TC07: NORMAL KEYBOARD INTERRUPT
    # ======================================

    def test_07_keyboard_interrupt(self):

        def streaming_action(producer):

            producer.on_data(
                self.create_trace(200)
            )

            raise KeyboardInterrupt()

        exit_code, output = self.execute_cli(

            streaming_action,

            arguments=[
                "--max-windows", "0"
            ]
        )

        self.assertEqual(exit_code, 130)

        self.assertEqual(
            len(self.sent_records), 1
        )

        self.assertIn(
            "keyboard_interrupt", output
        )

        self.assertIn(
            "FINAL RESULT: INTERRUPTED", output
        )

        self.seedlink_close.assert_called_once()

        self.mock_kafka.close.assert_called_once()


    # ======================================
    # TC08: INTERRUPTED KAFKA ACK
    # ======================================

    def test_08_publish_interrupted(self):

        future = MagicMock()

        future.get.side_effect = KeyboardInterrupt()

        self.mock_kafka.send.side_effect = None

        self.mock_kafka.send.return_value = future

        exit_code, output = self.execute_cli(
            self.successful_stream
        )

        self.assertEqual(exit_code, 1)

        self.assertIn(
            "publish_interrupted", output
        )

        self.assertIn(
            "FINAL RESULT: FAIL", output
        )

        self.assertIn(
            "Publisher faulted: True", output
        )

        self.seedlink_close.assert_called_once()

        self.mock_kafka.close.assert_called_once()


    # ======================================
    # TC09: SEEDLINK CLEANUP ERROR
    # ======================================

    def test_09_seedlink_cleanup_error(self):

        self.seedlink_close.side_effect = (
            RuntimeError(
                "Simulated SeedLink cleanup error"
            )
        )

        exit_code, output = self.execute_cli(
            self.successful_stream
        )

        self.assertEqual(exit_code, 1)

        self.assertIn(
            "cleanup_error", output
        )

        self.assertIn(
            "FINAL RESULT: FAIL", output
        )

        self.assertEqual(
            len(self.sent_records), 2
        )

        self.mock_kafka.close.assert_called_once()


    # ======================================
    # TC10: KAFKA CLEANUP ERROR
    # ======================================

    def test_10_kafka_cleanup_error(self):

        self.mock_kafka.close.side_effect = (
            RuntimeError(
                "Simulated Kafka cleanup error"
            )
        )

        exit_code, output = self.execute_cli(
            self.successful_stream
        )

        self.assertEqual(exit_code, 1)

        self.assertIn(
            "cleanup_error", output
        )

        self.assertIn(
            "FINAL RESULT: FAIL", output
        )

        self.seedlink_close.assert_called_once()

        self.mock_kafka.flush.assert_called_once()

        self.mock_kafka.close.assert_called_once()


    # ======================================
    # TC11: SESSION INTEGRITY FAILURE
    # ======================================

    def test_11_integrity_failure(self):

        def streaming_action(producer):

            # Introduce inconsistent statistics

            producer.published_samples = 1

            producer.on_data(
                self.create_trace(650)
            )

        exit_code, output = self.execute_cli(
            streaming_action
        )

        self.assertEqual(exit_code, 1)

        self.assertIn(
            "integrity_check_failed", output
        )

        self.assertIn(
            "Integrity result: FAIL", output
        )

        self.assertIn(
            "FINAL RESULT: FAIL", output
        )

        self.assertEqual(
            len(self.sent_records), 2
        )


    # ======================================
    # TC12: EMPTY SESSION
    # ======================================

    def test_12_empty_session(self):

        def streaming_action(producer):

            producer.on_terminate()

        exit_code, output = self.execute_cli(
            streaming_action
        )

        self.assertEqual(exit_code, 1)

        self.assertEqual(
            len(self.sent_records), 0
        )

        self.assertIn(
            "Integrity result: FAIL", output
        )

        self.assertIn(
            "FINAL RESULT: FAIL", output
        )


    # ======================================
    # TC13: INVALID CLI ARGUMENTS
    # ======================================

    def test_13_invalid_arguments(self):

        invalid_arguments = [

            ["--max-windows", "-1"],

            ["--window-seconds", "3"],

            ["--seedlink-timeout", "0"],

            ["--window-seconds", "nan"],

            ["--topic", ""]
        ]

        for arguments in invalid_arguments:

            with self.subTest(arguments=arguments):

                with redirect_stderr(self.output):

                    with self.assertRaises(
                        SystemExit
                    ) as context:

                        main(arguments)

                self.assertEqual(
                    context.exception.code, 2
                )

        self.kafka_constructor.assert_not_called()

        self.seedlink_connection.assert_not_called()


    # ======================================
    # TC14: CLEANUP ORDER
    # ======================================

    def test_14_cleanup_order(self):

        cleanup_order = []

        self.seedlink_close.side_effect = (
            lambda: cleanup_order.append(
                "seedlink_close"
            )
        )

        self.mock_kafka.flush.side_effect = (
            lambda **kwargs: cleanup_order.append(
                "kafka_flush"
            )
        )

        self.mock_kafka.close.side_effect = (
            lambda **kwargs: cleanup_order.append(
                "kafka_close"
            )
        )

        exit_code, output = self.execute_cli(
            self.successful_stream
        )

        self.assertEqual(exit_code, 0)

        self.assertEqual(

            cleanup_order,

            [
                "seedlink_close",

                "kafka_flush",

                "kafka_close"
            ]
        )

        self.assertIn(
            "FINAL RESULT: PASS", output
        )


# ==========================================
# TEST ENTRY POINT
# ==========================================

if __name__ == "__main__":

    print("=" * 60)

    print("GEOFON LIVE PRODUCER CLI TEST")

    print("=" * 60)

    suite = unittest.defaultTestLoader.loadTestsFromTestCase(
        TestGEOFONLiveCLI
    )

    runner = unittest.TextTestRunner(
        verbosity=2
    )

    result = runner.run(suite)

    print("\n" + "=" * 60)

    print("FINAL TEST SUMMARY")

    print("=" * 60)

    print("Total tests:", result.testsRun)

    print("Failures:", len(result.failures))

    print("Errors:", len(result.errors))

    print("Skipped:", len(result.skipped))

    if result.wasSuccessful():

        print("FINAL RESULT: PASS")

        sys.exit(0)

    else:

        print("FINAL RESULT: FAIL")

        sys.exit(1)