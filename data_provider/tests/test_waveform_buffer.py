
import json
import sys
import unittest

from pathlib import Path

import numpy as np

from obspy import UTCDateTime, read


# ==========================================
# PROJECT CONFIGURATION
# ==========================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(PROJECT_ROOT))

from data_provider.waveform_buffer import WaveformBuffer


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

SAMPLING_RATE = 20

WINDOW_SECONDS = 10

WINDOW_SAMPLES = 200

START_TIME = UTCDateTime(
    "2026-12-15T12:00:00Z"
)


# ==========================================
# TEST CLASS
# ==========================================

class TestWaveformBuffer(unittest.TestCase):

    def setUp(self):

        self.buffer = WaveformBuffer(
            sampling_rate=SAMPLING_RATE,
            window_seconds=WINDOW_SECONDS
        )

    # ======================================
    # HELPER: SAMPLE BALANCE
    # ======================================

    def assert_sample_balance(self):

        stats = self.buffer.get_statistics()

        self.assertEqual(
            stats["received_samples"],
            stats["emitted_samples"]
            + stats["remaining_samples"]
            + stats["discarded_samples"]
        )

    # ======================================
    # TC01: INCOMPLETE WINDOW
    # ======================================

    def test_01_incomplete_window(self):

        samples = np.arange(
            100,
            dtype=np.int32
        )

        windows = self.buffer.append(
            samples,
            START_TIME
        )

        self.assertEqual(len(windows), 0)

        self.assertEqual(
            self.buffer.remaining_samples,
            100
        )

        self.assert_sample_balance()

    # ======================================
    # TC02: EXACT WINDOW
    # ======================================

    def test_02_exact_window(self):

        samples = np.arange(
            200,
            dtype=np.int32
        )

        windows = self.buffer.append(
            samples,
            START_TIME
        )

        self.assertEqual(len(windows), 1)

        window = windows[0]

        self.assertEqual(
            window["sample_count"],
            200
        )

        self.assertEqual(
            window["waveform"],
            samples.tolist()
        )

        self.assertEqual(
            window["amplitude"],
            199.0
        )

        self.assertEqual(
            window["amplitude_unit"],
            "counts"
        )

        self.assertEqual(
            UTCDateTime(
                window["waveform_start_time"]
            ),
            START_TIME
        )

        self.assertEqual(
            UTCDateTime(
                window["waveform_end_time"]
            ),
            START_TIME + 9.95
        )

        self.assertEqual(
            self.buffer.remaining_samples,
            0
        )

        self.assert_sample_balance()

    # ======================================
    # TC03: MULTIPLE WINDOWS
    # ======================================

    def test_03_multiple_windows(self):

        samples = np.arange(
            446,
            dtype=np.int32
        )

        windows = self.buffer.append(
            samples,
            START_TIME
        )

        self.assertEqual(len(windows), 2)

        self.assertEqual(
            self.buffer.remaining_samples,
            46
        )

        combined = (
            windows[0]["waveform"]
            + windows[1]["waveform"]
        )

        self.assertEqual(
            combined,
            samples[:400].tolist()
        )

        self.assert_sample_balance()

    # ======================================
    # TC04: CONTINUOUS PACKETS
    # ======================================

    def test_04_continuous_packets(self):

        packet1 = np.arange(
            446,
            dtype=np.int32
        )

        packet2 = np.arange(
            446,
            873,
            dtype=np.int32
        )

        windows1 = self.buffer.append(
            packet1,
            START_TIME
        )

        windows2 = self.buffer.append(
            packet2,
            START_TIME + 446 / SAMPLING_RATE
        )

        windows = windows1 + windows2

        self.assertEqual(len(windows), 4)

        self.assertEqual(
            self.buffer.remaining_samples,
            73
        )

        combined = [
            sample
            for window in windows
            for sample in window["waveform"]
        ]

        self.assertEqual(
            combined,
            list(range(800))
        )

        stats = self.buffer.get_statistics()

        self.assertEqual(stats["gap_count"], 0)

        self.assertEqual(stats["overlap_count"], 0)

        self.assert_sample_balance()

    # ======================================
    # TC05: GAP DETECTION
    # ======================================

    def test_05_gap_detection(self):

        packet1 = np.arange(
            150,
            dtype=np.int32
        )

        packet2 = np.arange(
            1000,
            1200,
            dtype=np.int32
        )

        self.buffer.append(
            packet1,
            START_TIME
        )

        # Expected next time: 7.5 seconds
        # Actual next time: 9.5 seconds
        # Gap: 2 seconds

        packet2_start = START_TIME + 9.5

        windows = self.buffer.append(
            packet2,
            packet2_start
        )

        self.assertEqual(len(windows), 1)

        self.assertEqual(
            windows[0]["waveform"],
            packet2.tolist()
        )

        self.assertEqual(
            UTCDateTime(
                windows[0]["waveform_start_time"]
            ),
            packet2_start
        )

        stats = self.buffer.get_statistics()

        self.assertEqual(stats["gap_count"], 1)

        self.assertEqual(
            stats["discarded_samples"],
            150
        )

        self.assertEqual(
            stats["remaining_samples"],
            0
        )

        self.assert_sample_balance()

    # ======================================
    # TC06: PARTIAL OVERLAP
    # ======================================

    def test_06_partial_overlap(self):

        packet1 = np.arange(
            150,
            dtype=np.int32
        )

        packet2 = np.arange(
            100,
            300,
            dtype=np.int32
        )

        self.buffer.append(
            packet1,
            START_TIME
        )

        # 50 overlapping samples

        windows = self.buffer.append(
            packet2,
            START_TIME + 5
        )

        self.assertEqual(len(windows), 1)

        self.assertEqual(
            windows[0]["waveform"],
            list(range(200))
        )

        stats = self.buffer.get_statistics()

        self.assertEqual(
            stats["overlap_count"],
            1
        )

        self.assertEqual(
            stats["discarded_samples"],
            50
        )

        self.assertEqual(
            stats["remaining_samples"],
            100
        )

        self.assert_sample_balance()

    # ======================================
    # TC07: DUPLICATE PACKET
    # ======================================

    def test_07_duplicate_packet(self):

        packet = np.arange(
            200,
            dtype=np.int32
        )

        first = self.buffer.append(
            packet,
            START_TIME
        )

        duplicate = self.buffer.append(
            packet,
            START_TIME
        )

        self.assertEqual(len(first), 1)

        self.assertEqual(len(duplicate), 0)

        stats = self.buffer.get_statistics()

        self.assertEqual(
            stats["overlap_count"],
            1
        )

        self.assertEqual(
            stats["discarded_samples"],
            200
        )

        self.assertEqual(
            stats["emitted_windows"],
            1
        )

        self.assert_sample_balance()

    # ======================================
    # TC08: EMPTY PACKET
    # ======================================

    def test_08_empty_packet(self):

        samples = np.array(
            [],
            dtype=np.int32
        )

        windows = self.buffer.append(
            samples,
            START_TIME
        )

        self.assertEqual(len(windows), 0)

        self.assertEqual(
            self.buffer.remaining_samples,
            0
        )

        self.assertEqual(
            self.buffer.total_received_samples,
            0
        )

        self.assert_sample_balance()

    # ======================================
    # TC09: INVALID INPUT
    # ======================================

    def test_09_invalid_input(self):

        invalid_configs = [
            (0, 10),
            (-20, 10),
            (20, 0),
            (20, -10),
            (float("nan"), 10),
            (20, float("inf")),
            (20, 0.123)
        ]

        for rate, duration in invalid_configs:

            with self.subTest(
                rate=rate,
                duration=duration
            ):

                with self.assertRaises(ValueError):

                    WaveformBuffer(
                        rate,
                        duration
                    )

        invalid_packets = [
            np.array(
                [1.2, 2.5],
                dtype=np.float64
            ),

            np.array(
                [[1, 2], [3, 4]],
                dtype=np.int32
            ),

            np.array(
                ["invalid", "data"]
            ),

            np.array(
                [True, False]
            )
        ]

        for samples in invalid_packets:

            with self.subTest(
                dtype=str(samples.dtype)
            ):

                with self.assertRaises(ValueError):

                    self.buffer.append(
                        samples,
                        START_TIME
                    )

        self.assert_sample_balance()

    # ======================================
    # HELPER: REAL GEOFON DATA
    # ======================================

    def load_real_waveform(self):

        stream = read(str(MSEED_FILE))

        self.assertEqual(len(stream), 1)

        self.assertEqual(
            len(stream.get_gaps()),
            0
        )

        trace = stream[0]

        self.assertEqual(
            trace.stats.sampling_rate,
            SAMPLING_RATE
        )

        self.assertEqual(
            trace.stats.npts,
            6638
        )

        return trace

    def feed_real_packets(self):

        trace = self.load_real_waveform()

        # Packet sizes recorded during
        # the original GEOFON collection

        packet_sizes = [
            446, 427, 421, 435, 448,
            465, 454, 451, 445, 442,
            440, 452, 430, 434, 448
        ]

        self.assertEqual(
            sum(packet_sizes),
            trace.stats.npts
        )

        windows = []

        offset = 0

        for size in packet_sizes:

            samples = trace.data[
                offset:offset + size
            ]

            packet_start = (
                trace.stats.starttime
                + offset / SAMPLING_RATE
            )

            emitted = self.buffer.append(
                samples,
                packet_start
            )

            windows.extend(emitted)

            offset += size

            self.assert_sample_balance()

        return windows, trace

    # ======================================
    # TC10: REAL GEOFON MINISEED
    # ======================================

    def test_10_real_geofon_data(self):

        windows, trace = (
            self.feed_real_packets()
        )

        stats = self.buffer.get_statistics()

        self.assertEqual(len(windows), 33)

        self.assertEqual(
            stats["received_samples"],
            6638
        )

        self.assertEqual(
            stats["emitted_samples"],
            6600
        )

        self.assertEqual(
            stats["remaining_samples"],
            38
        )

        self.assertEqual(
            stats["discarded_samples"],
            0
        )

        self.assertEqual(stats["gap_count"], 0)

        self.assertEqual(stats["overlap_count"], 0)

        combined = [
            sample
            for window in windows
            for sample in window["waveform"]
        ]

        self.assertTrue(
            np.array_equal(
                combined,
                trace.data[:6600]
            )
        )

        self.assertTrue(
            np.array_equal(
                self.buffer.buffer,
                trace.data[6600:]
            )
        )

        print("\nReal GEOFON statistics:")

        print(
            json.dumps(
                stats,
                indent=4
            )
        )

        self.assert_sample_balance()

    # ======================================
    # TC11: ORIGINAL JSONL CONSISTENCY
    # ======================================

    def test_11_jsonl_consistency(self):

        windows, _ = self.feed_real_packets()

        with open(
            JSONL_FILE,
            "r",
            encoding="utf-8"
        ) as file:

            originals = [
                json.loads(line)
                for line in file
                if line.strip()
            ]

        self.assertEqual(
            len(windows),
            len(originals)
        )

        verified_samples = 0

        for index, (window, original) in enumerate(
            zip(windows, originals),
            start=1
        ):

            with self.subTest(window=index):

                for field in (
                    "waveform",
                    "sampling_rate",
                    "sample_count",
                    "window_seconds",
                    "amplitude",
                    "amplitude_unit"
                ):

                    self.assertEqual(
                        window[field],
                        original[field],
                        msg=f"Mismatch: {field}"
                    )

                for field in (
                    "waveform_start_time",
                    "waveform_end_time"
                ):

                    self.assertEqual(
                        UTCDateTime(window[field]),
                        UTCDateTime(original[field])
                    )

                verified_samples += (
                    window["sample_count"]
                )

        self.assertEqual(
            verified_samples,
            6600
        )

        print(
            "\nVerified JSONL samples:",
            verified_samples
        )

        self.assert_sample_balance()

    # ======================================
    # TC12: SAMPLE BALANCE
    # ======================================

    def test_12_sample_balance(self):

        # Continuous packet

        self.buffer.append(
            np.arange(446, dtype=np.int32),
            START_TIME
        )

        self.assert_sample_balance()

        # Continuous packet

        self.buffer.append(
            np.arange(446, 873, dtype=np.int32),
            START_TIME + 446 / SAMPLING_RATE
        )

        self.assert_sample_balance()

        # Partial overlap: 50 samples

        self.buffer.append(
            np.arange(823, 1123, dtype=np.int32),
            START_TIME + 823 / SAMPLING_RATE
        )

        self.assert_sample_balance()

        # Gap: 2 seconds

        self.buffer.append(
            np.arange(2000, 2450, dtype=np.int32),
            START_TIME + 1123 / SAMPLING_RATE + 2
        )

        self.assert_sample_balance()

        stats = self.buffer.get_statistics()

        self.assertEqual(
            stats["received_samples"],
            1623
        )

        self.assertEqual(
            stats["emitted_samples"],
            1400
        )

        self.assertEqual(
            stats["emitted_windows"],
            7
        )

        self.assertEqual(
            stats["remaining_samples"],
            50
        )

        self.assertEqual(
            stats["discarded_samples"],
            173
        )

        self.assertEqual(stats["gap_count"], 1)

        self.assertEqual(stats["overlap_count"], 1)

        print("\nSample balance statistics:")

        print(
            json.dumps(
                stats,
                indent=4
            )
        )


# ==========================================
# TEST RUNNER
# ==========================================

if __name__ == "__main__":

    print("=" * 60, flush=True)

    print(
        "GEOFON WAVEFORM BUFFER TEST",
        flush=True
    )

    print("=" * 60, flush=True)

    suite = (
        unittest.defaultTestLoader
        .loadTestsFromTestCase(
            TestWaveformBuffer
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
        and result.testsRun == 12
    )

    print(
        "\nFINAL RESULT:",
        "PASS" if passed else "FAIL"
    )

    sys.exit(0 if passed else 1)
