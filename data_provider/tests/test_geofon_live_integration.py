
import json
import sys
import unittest

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np

from obspy import Trace, UTCDateTime, read


# ==========================================
# PROJECT CONFIGURATION
# ==========================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(PROJECT_ROOT))

from data_provider.geofon_live_producer import (
    GEOFONLiveProducer,
    LiveProducerStop
)

from services.p_wave_detector.detector import (
    detect_p_wave
)


DATA_DIR = (
    PROJECT_ROOT
    / "data_provider"
    / "data"
    / "geofon"
)

MSEED_FILE = (
    DATA_DIR
    / "GE_MORC_BHZ_20261215_121148.mseed"
)

JSONL_FILE = (
    DATA_DIR
    / "GE_MORC_BHZ_20261215_121148.jsonl"
)

PACKET_SIZES = [
    446, 427, 421, 435, 448,
    465, 454, 451, 445, 442,
    440, 452, 430, 434, 448
]

START_TIME = UTCDateTime(
    "2026-12-15T12:00:00Z"
)

SAMPLING_RATE = 20.0

WINDOW_SAMPLES = 200


# ==========================================
# TEST CLASS
# ==========================================

class TestGEOFONLiveIntegration(
    unittest.TestCase
):

    @classmethod
    def setUpClass(cls):

        stream = read(str(MSEED_FILE))

        if len(stream) != 1:
            raise RuntimeError(
                "Expected one MiniSEED trace"
            )

        if stream.get_gaps():
            raise RuntimeError(
                "MiniSEED contains gaps"
            )

        cls.real_trace = stream[0]

        if cls.real_trace.stats.npts != 6638:
            raise RuntimeError(
                "Unexpected sample count"
            )

        if sum(PACKET_SIZES) != 6638:
            raise RuntimeError(
                "Invalid packet sizes"
            )

        with open(
            JSONL_FILE,
            "r",
            encoding="utf-8"
        ) as file:

            cls.original_messages = [
                json.loads(line)
                for line in file
                if line.strip()
            ]


    # ======================================
    # MOCK KAFKA
    # ======================================

    def setUp(self):

        self.sent_records = []

        self.mock_producer = MagicMock()

        self.mock_producer.partitions_for.return_value = {
            0, 1, 2
        }

        self.mock_producer.send.side_effect = (
            self.mock_send
        )

        self.patcher = patch(
            "data_provider.geofon_kafka_publisher.KafkaProducer",
            return_value=self.mock_producer
        )

        self.patcher.start()

        self.addCleanup(self.patcher.stop)


    def mock_send(
        self,
        topic,
        key=None,
        value=None
    ):

        offset = len(self.sent_records)

        self.sent_records.append({
            "topic": topic,
            "key": key,
            "value": value,
            "message": json.loads(
                value.decode("utf-8")
            ),
            "partition": 0,
            "offset": offset
        })

        future = MagicMock()

        future.get.return_value = (
            SimpleNamespace(
                topic=topic,
                partition=0,
                offset=offset
            )
        )

        return future


    # ======================================
    # TEST HELPERS
    # ======================================

    def create_producer(
        self,
        max_windows=0,
        connect=True
    ):

        producer = GEOFONLiveProducer(
            max_windows=max_windows
        )

        self.addCleanup(
            producer.publisher.close
        )

        if connect:

            producer.connect_publisher()

        return producer


    def create_trace(
        self,
        samples,
        start_time=START_TIME
    ):

        return Trace(
            data=np.asarray(
                samples,
                dtype=np.int32
            ),
            header={
                "network": "GE",
                "station": "MORC",
                "location": "",
                "channel": "BHZ",
                "sampling_rate": SAMPLING_RATE,
                "starttime": start_time
            }
        )


    def create_real_packets(self):

        packets = []

        cursor = 0

        for packet_size in PACKET_SIZES:

            packet = self.real_trace.copy()

            packet.data = (
                self.real_trace.data[
                    cursor:cursor + packet_size
                ].copy()
            )

            packet.stats.starttime = (
                self.real_trace.stats.starttime
                + cursor
                / self.real_trace.stats.sampling_rate
            )

            packets.append(packet)

            cursor += packet_size

        return packets


    def get_messages(self):

        return [
            record["message"]
            for record in self.sent_records
        ]


    def verify_sample_balance(self, producer):

        stats = producer.get_producer_statistics()

        buffer_stats = stats["waveform_buffer"]

        self.assertEqual(
            buffer_stats["received_samples"],
            buffer_stats["emitted_samples"]
            + buffer_stats["remaining_samples"]
            + buffer_stats["discarded_samples"]
        )

        self.assertEqual(
            stats["generated_samples"],
            stats["published_samples"]
            + stats["skipped_samples"]
        )


    # ======================================
    # TC01: DEFAULT CONFIGURATION
    # ======================================

    def test_01_default_configuration(self):

        producer = self.create_producer(
            connect=False
        )

        stats = producer.get_producer_statistics()

        self.assertEqual(
            producer.window_seconds, 10
        )

        self.assertEqual(
            producer.max_windows, 0
        )

        self.assertEqual(
            producer.topic,
            "seismic_raw_geofon_test"
        )

        self.assertIsNone(
            producer.waveform_buffer
        )

        self.assertEqual(
            stats["generated_messages"], 0
        )

        self.assertEqual(
            stats["published_samples"], 0
        )


    # ======================================
    # TC02: INVALID CONFIGURATION
    # ======================================

    def test_02_invalid_configuration(self):

        for value in (
            0, -1, 4.9, True,
            float("nan"), float("inf")
        ):

            with self.subTest(window=value):

                with self.assertRaises(ValueError):

                    GEOFONLiveProducer(
                        window_seconds=value
                    )

        for value in (-1, 1.5, True, "10"):

            with self.subTest(max_windows=value):

                with self.assertRaises(ValueError):

                    GEOFONLiveProducer(
                        max_windows=value
                    )


    # ======================================
    # TC03: PUBLISHER NOT CONNECTED
    # ======================================

    def test_03_publisher_not_connected(self):

        producer = self.create_producer(
            connect=False
        )

        trace = self.create_trace(
            np.arange(200)
        )

        with self.assertRaises(RuntimeError):

            producer.on_data(trace)

        self.assertEqual(
            len(self.sent_records), 0
        )


    # ======================================
    # TC04: INCOMPLETE WINDOW
    # ======================================

    def test_04_incomplete_window(self):

        producer = self.create_producer()

        trace = self.create_trace(
            np.arange(100)
        )

        producer.on_data(trace)

        self.assertEqual(
            len(self.sent_records), 0
        )

        self.assertEqual(
            producer.waveform_buffer.remaining_samples,
            100
        )

        self.verify_sample_balance(producer)


    # ======================================
    # TC05: MULTIPLE WINDOWS
    # ======================================

    def test_05_multiple_windows(self):

        producer = self.create_producer()

        trace = self.create_trace(
            np.arange(446)
        )

        producer.on_data(trace)

        stats = producer.get_producer_statistics()

        self.assertEqual(
            len(self.sent_records), 2
        )

        self.assertEqual(
            stats["generated_windows"], 2
        )

        self.assertEqual(
            stats["published_samples"], 400
        )

        self.assertEqual(
            producer.waveform_buffer.remaining_samples,
            46
        )

        self.verify_sample_balance(producer)


    # ======================================
    # TC06: CONTINUOUS PACKETS
    # ======================================

    def test_06_continuous_packets(self):

        producer = self.create_producer()

        first = self.create_trace(
            np.arange(446)
        )

        second = self.create_trace(
            np.arange(446, 873),
            START_TIME + 446 / SAMPLING_RATE
        )

        producer.on_data(first)

        producer.on_data(second)

        messages = self.get_messages()

        combined = [
            sample
            for message in messages
            for sample in message["waveform"]
        ]

        self.assertEqual(
            len(messages), 4
        )

        self.assertEqual(
            combined,
            list(range(800))
        )

        self.assertEqual(
            producer.waveform_buffer.remaining_samples,
            73
        )

        self.verify_sample_balance(producer)


    # ======================================
    # TC07: MAX WINDOWS
    # ======================================

    def test_07_max_windows(self):

        producer = self.create_producer(
            max_windows=2
        )

        trace = self.create_trace(
            np.arange(650)
        )

        with self.assertRaisesRegex(
            LiveProducerStop,
            "max_windows_reached"
        ):

            producer.on_data(trace)

        stats = producer.get_producer_statistics()

        self.assertEqual(
            len(self.sent_records), 2
        )

        self.assertEqual(
            stats["generated_windows"], 3
        )

        self.assertEqual(
            stats["skipped_windows"], 1
        )

        self.assertEqual(
            stats["skipped_samples"], 200
        )

        self.assertEqual(
            stats["published_samples"], 400
        )

        self.assertEqual(
            producer.waveform_buffer.remaining_samples,
            50
        )

        self.verify_sample_balance(producer)


    # ======================================
    # TC08: EXACT MAX WINDOWS
    # ======================================

    def test_08_exact_max_windows(self):

        producer = self.create_producer(
            max_windows=2
        )

        trace = self.create_trace(
            np.arange(400)
        )

        with self.assertRaisesRegex(
            LiveProducerStop,
            "max_windows_reached"
        ):

            producer.on_data(trace)

        self.assertEqual(
            len(self.sent_records), 2
        )

        self.assertEqual(
            producer.skipped_windows, 0
        )

        self.assertEqual(
            producer.skipped_samples, 0
        )

        self.verify_sample_balance(producer)


    # ======================================
    # TC09: JSON AND PARTITION KEY
    # ======================================

    def test_09_json_and_partition_key(self):

        producer = self.create_producer()

        trace = self.create_trace(
            np.arange(-100, 100)
        )

        producer.on_data(trace)

        record = self.sent_records[0]

        message = record["message"]

        self.assertEqual(
            record["key"],
            b"GE.MORC..BHZ"
        )

        self.assertIsInstance(
            record["value"], bytes
        )

        self.assertEqual(
            message["event_type"],
            "seismic.raw"
        )

        self.assertEqual(
            message["schema_version"], "1.0"
        )

        self.assertEqual(
            message["data_source"], "geofon"
        )

        self.assertEqual(
            message["ingestion_mode"], "live"
        )

        self.assertEqual(
            message["signal_type"], "unknown"
        )

        self.assertEqual(
            message["amplitude_unit"], "counts"
        )

        self.assertEqual(
            message["amplitude"], 100.0
        )

        self.assertEqual(
            message["sample_count"], 200
        )

        self.assertEqual(
            message["waveform"],
            list(range(-100, 100))
        )

        self.assertIsNone(message["latitude"])

        self.assertIsNone(message["longitude"])


    # ======================================
    # TC10: REAL MINISEED INTEGRATION
    # ======================================

    def test_10_real_miniseed(self):

        producer = self.create_producer()

        for packet in self.create_real_packets():

            producer.on_data(packet)

        stats = producer.get_producer_statistics()

        buffer_stats = stats["waveform_buffer"]

        kafka_stats = stats["kafka_publisher"]

        self.assertEqual(
            producer.packet_count, 15
        )

        self.assertEqual(
            producer.sample_count, 6638
        )

        self.assertEqual(
            stats["generated_windows"], 33
        )

        self.assertEqual(
            stats["generated_messages"], 33
        )

        self.assertEqual(
            stats["published_samples"], 6600
        )

        self.assertEqual(
            buffer_stats["remaining_samples"], 38
        )

        self.assertEqual(
            buffer_stats["discarded_samples"], 0
        )

        self.assertEqual(
            buffer_stats["gap_count"], 0
        )

        self.assertEqual(
            buffer_stats["overlap_count"], 0
        )

        self.assertEqual(
            kafka_stats["successful_messages"], 33
        )

        self.assertEqual(
            kafka_stats["failed_messages"], 0
        )

        combined = [
            sample
            for message in self.get_messages()
            for sample in message["waveform"]
        ]

        np.testing.assert_array_equal(
            combined,
            self.real_trace.data[:6600]
        )

        self.verify_sample_balance(producer)

        print("\n--- REAL DATA SUMMARY ---")

        print("Received packets: 15")

        print("Received samples: 6638")

        print("Published messages: 33")

        print("Verified samples: 6600")

        print("Remaining samples: 38")

        print("Waveform integrity: PASS")


    # ======================================
    # TC11: JSONL AND DETECTOR COMPARISON
    # ======================================

    def test_11_reference_comparison(self):

        producer = self.create_producer()

        for packet in self.create_real_packets():

            producer.on_data(packet)

        messages = self.get_messages()

        self.assertEqual(
            len(messages),
            len(self.original_messages)
        )

        triggered_count = 0

        verified_samples = 0

        event_ids = set()

        for index, (message, original) in enumerate(
            zip(
                messages,
                self.original_messages
            ),
            start=1
        ):

            self.assertEqual(
                message["sequence"], index
            )

            self.assertEqual(
                message["event_id"],
                f"{producer.message_builder.run_id}-{index:06d}"
            )

            event_ids.add(
                message["event_id"]
            )

            for field in (
                "waveform",
                "amplitude",
                "amplitude_unit",
                "sample_count",
                "sampling_rate",
                "window_seconds",
                "station_id",
                "network",
                "station",
                "location",
                "channel",
                "latitude",
                "longitude",
                "data_source",
                "signal_type"
            ):

                self.assertEqual(
                    message[field],
                    original[field],
                    msg=f"Mismatch: {field}"
                )

            for field in (
                "waveform_start_time",
                "waveform_end_time"
            ):

                self.assertAlmostEqual(
                    UTCDateTime(message[field])
                    - UTCDateTime(original[field]),
                    0.0,
                    places=6
                )

            actual = detect_p_wave(message)

            expected = detect_p_wave(original)

            for field in (
                "p_wave_detected",
                "detection_method",
                "trigger_index",
                "trigger_time_seconds",
                "sample_count",
                "sampling_rate",
                "window_seconds",
                "threshold",
                "sta_seconds",
                "lta_seconds"
            ):

                self.assertEqual(
                    actual[field],
                    expected[field],
                    msg=f"Detection mismatch: {field}"
                )

            self.assertAlmostEqual(
                actual["max_sta_lta_ratio"],
                expected["max_sta_lta_ratio"],
                places=9
            )

            if actual["p_wave_detected"]:

                triggered_count += 1

            verified_samples += (
                message["sample_count"]
            )

        self.assertEqual(len(event_ids), 33)

        self.assertEqual(verified_samples, 6600)

        self.assertEqual(triggered_count, 13)

        print("\n--- REFERENCE COMPARISON ---")

        print("Unique Event IDs: 33")

        print("Verified samples: 6600")

        print("Triggered windows: 13")

        print("Not triggered windows: 20")

        print("JSONL consistency: PASS")

        print("Detector consistency: PASS")


    # ======================================
    # TC12: REAL DATA WITH MAX WINDOWS
    # ======================================

    def test_12_real_data_max_windows(self):

        producer = self.create_producer(
            max_windows=10
        )

        stopped = False

        for packet in self.create_real_packets():

            try:

                producer.on_data(packet)

            except LiveProducerStop as error:

                self.assertEqual(
                    str(error),
                    "max_windows_reached"
                )

                stopped = True

                break

        self.assertTrue(stopped)

        stats = producer.get_producer_statistics()

        self.assertEqual(
            len(self.sent_records), 10
        )

        self.assertEqual(
            stats["published_samples"], 2000
        )

        self.assertEqual(
            stats["generated_messages"], 10
        )

        self.assertEqual(
            stats["generated_windows"], 10
        )

        self.assertEqual(
            producer.packet_count, 5
        )

        self.assertEqual(
            producer.sample_count, 2177
        )

        self.assertEqual(
            producer.waveform_buffer.remaining_samples,
            177
        )

        combined = [
            sample
            for message in self.get_messages()
            for sample in message["waveform"]
        ]

        np.testing.assert_array_equal(
            combined,
            self.real_trace.data[:2000]
        )

        self.verify_sample_balance(producer)

        print("\n--- MAX WINDOWS SUMMARY ---")

        print("Max windows: 10")

        print("Received packets: 5")

        print("Received samples: 2177")

        print("Published samples: 2000")

        print("Remaining samples: 177")

        print("Max windows integrity: PASS")


# ==========================================
# MAIN
# ==========================================

if __name__ == "__main__":

    print("=" * 60)

    print("GEOFON LIVE PRODUCER INTEGRATION TEST")

    print("=" * 60)

    suite = unittest.defaultTestLoader.loadTestsFromTestCase(
        TestGEOFONLiveIntegration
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

    if result.wasSuccessful():

        print("FINAL RESULT: PASS")

    else:

        print("FINAL RESULT: FAIL")

        sys.exit(1)
