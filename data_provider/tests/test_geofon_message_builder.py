
import json
import sys
import unittest

from pathlib import Path
from copy import deepcopy

import numpy as np

from obspy import UTCDateTime, read


PROJECT_ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(0, str(PROJECT_ROOT))

from data_provider.waveform_buffer import WaveformBuffer

from data_provider.geofon_message_builder import (
    GEOFONMessageBuilder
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


class TestGEOFONMessageBuilder(unittest.TestCase):

    def setUp(self):

        self.builder = GEOFONMessageBuilder()

        self.buffer = WaveformBuffer(20, 10)

        self.start_time = UTCDateTime(
            "2026-12-15T12:00:00Z"
        )

        samples = np.arange(
            -100,
            100,
            dtype=np.int32
        )

        self.window = self.buffer.append(
            samples,
            self.start_time
        )[0]

    def build_message(self, window=None, **kwargs):

        metadata = {

            "network": "GE",

            "station": "MORC",

            "location": "",

            "channel": "BHZ"
        }

        metadata.update(kwargs)

        return self.builder.build(
            self.window if window is None else window,
            **metadata
        )

    # TC01: MESSAGE SCHEMA

    def test_01_message_schema(self):

        message = self.build_message()

        self.assertEqual(
            message["schema_version"], "1.0"
        )

        self.assertEqual(
            message["event_type"], "seismic.raw"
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
            message["sample_count"], 200
        )

        self.assertEqual(
            message["amplitude"], 100.0
        )

        self.assertIsNone(message["latitude"])

        self.assertIsNone(message["longitude"])

    # TC02: EVENT ID AND SEQUENCE

    def test_02_event_id_sequence(self):

        messages = [
            self.build_message()
            for _ in range(5)
        ]

        self.assertEqual(
            [m["sequence"] for m in messages],
            [1, 2, 3, 4, 5]
        )

        ids = {
            message["event_id"]
            for message in messages
        }

        self.assertEqual(len(ids), 5)

        for index, message in enumerate(
            messages,
            start=1
        ):

            self.assertEqual(
                message["event_id"],
                f"{self.builder.run_id}-{index:06d}"
            )

    # TC03: TIMESTAMP PRESERVATION

    def test_03_timestamp_preservation(self):

        before = UTCDateTime()

        message = self.build_message()

        after = UTCDateTime()

        timestamp = UTCDateTime(
            message["timestamp"]
        )

        self.assertGreaterEqual(
            timestamp,
            before - 0.001
        )

        self.assertLessEqual(
            timestamp,
            after
        )

        self.assertEqual(
            message["waveform_start_time"],
            self.window["waveform_start_time"]
        )

        self.assertEqual(
            message["waveform_end_time"],
            self.window["waveform_end_time"]
        )

    # TC04: PARTITION KEY

    def test_04_partition_key(self):

        message = self.build_message()

        key = self.builder.build_message_key(
            message
        )

        self.assertEqual(
            key,
            "GE.MORC..BHZ"
        )

        self.assertEqual(
            message["station_id"],
            "GE.MORC"
        )

    # TC05: JSON SERIALIZATION

    def test_05_json_serialization(self):

        message = self.build_message()

        encoded = json.dumps(
            message,
            allow_nan=False
        ).encode("utf-8")

        decoded = json.loads(
            encoded.decode("utf-8")
        )

        self.assertEqual(
            decoded,
            message
        )

    # TC06: INVALID WAVEFORM WINDOW

    def test_06_invalid_window(self):

        invalid_values = [

            ("sample_count", 199),

            ("sampling_rate", 0),

            ("window_seconds", 5),

            ("amplitude", 999),

            ("amplitude_unit", "unknown"),

            ("waveform", []),

            (
                "waveform_end_time",
                str(self.start_time + 5)
            )
        ]

        for field, value in invalid_values:

            with self.subTest(field=field):

                invalid = deepcopy(self.window)

                invalid[field] = value

                with self.assertRaises(ValueError):

                    self.build_message(invalid)

        missing = deepcopy(self.window)

        del missing["waveform"]

        with self.assertRaises(ValueError):

            self.build_message(missing)

        self.assertEqual(
            self.builder.sequence,
            0
        )

        valid = self.build_message()

        self.assertEqual(
            valid["sequence"],
            1
        )

    # TC07: INVALID STATION METADATA

    def test_07_invalid_metadata(self):

        invalid_values = [

            {"network": ""},

            {"station": ""},

            {"channel": ""},

            {"location": None},

            {"latitude": 91},

            {"longitude": -181},

            {"latitude": float("nan")}
        ]

        for metadata in invalid_values:

            with self.subTest(metadata=metadata):

                with self.assertRaises(ValueError):

                    self.build_message(**metadata)

        self.assertEqual(
            self.builder.sequence,
            0
        )

    # TC08: WAVEFORM INDEPENDENCE

    def test_08_waveform_independence(self):

        message = self.build_message()

        original_value = self.window["waveform"][0]

        message["waveform"][0] = 99999

        self.assertEqual(
            self.window["waveform"][0],
            original_value
        )

    # TC09: REAL GEOFON DATA

    def test_09_real_geofon_data(self):

        stream = read(str(MSEED_FILE))

        self.assertEqual(len(stream), 1)

        self.assertEqual(
            len(stream.get_gaps()),
            0
        )

        trace = stream[0]

        buffer = WaveformBuffer(
            trace.stats.sampling_rate,
            10
        )

        windows = buffer.append(
            trace.data,
            trace.stats.starttime
        )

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

        self.assertEqual(len(windows), 33)

        self.assertEqual(len(originals), 33)

        triggered = 0

        not_triggered = 0

        verified_samples = 0

        event_ids = set()

        for window, original in zip(
            windows,
            originals
        ):

            message = self.builder.build(
                window=window,
                network=trace.stats.network,
                station=trace.stats.station,
                location=trace.stats.location,
                channel=trace.stats.channel
            )

            for field in (
                "waveform",
                "sample_count",
                "sampling_rate",
                "window_seconds",
                "amplitude",
                "amplitude_unit",
                "station_id",
                "network",
                "station",
                "location",
                "channel"
            ):

                self.assertEqual(
                    message[field],
                    original[field]
                )

            for field in (
                "waveform_start_time",
                "waveform_end_time"
            ):

                self.assertEqual(
                    UTCDateTime(message[field]),
                    UTCDateTime(original[field])
                )

            self.assertEqual(
                message["ingestion_mode"],
                "live"
            )

            self.assertNotIn(
                message["event_id"],
                event_ids
            )

            event_ids.add(
                message["event_id"]
            )

            # Check JSON compatibility

            message = json.loads(
                json.dumps(
                    message,
                    allow_nan=False
                )
            )

            # Check P-wave Detector compatibility

            result = detect_p_wave(message)

            expected = detect_p_wave(original)

            self.assertEqual(
                result["detection_method"],
                "classic_sta_lta"
            )

            self.assertEqual(
                result["p_wave_detected"],
                expected["p_wave_detected"]
            )

            self.assertAlmostEqual(
                result["max_sta_lta_ratio"],
                expected["max_sta_lta_ratio"],
                places=9
            )

            self.assertEqual(
                result["trigger_index"],
                expected["trigger_index"]
            )

            if result["p_wave_detected"]:

                triggered += 1

            else:

                not_triggered += 1

            verified_samples += (
                message["sample_count"]
            )

        self.assertEqual(
            verified_samples,
            6600
        )

        self.assertEqual(len(event_ids), 33)

        self.assertEqual(triggered, 13)

        self.assertEqual(not_triggered, 20)

        self.assertEqual(
            buffer.remaining_samples,
            38
        )

        print("\nReal GEOFON verification:")

        print("Messages:", len(windows))

        print("Unique Event IDs:", len(event_ids))

        print("Verified samples:", verified_samples)

        print("Triggered windows:", triggered)

        print("Not triggered windows:", not_triggered)

        print("Remaining samples:", buffer.remaining_samples)

        print("Detector compatibility: PASS")


if __name__ == "__main__":

    print("=" * 60)

    print("GEOFON MESSAGE BUILDER TEST")

    print("=" * 60)

    suite = unittest.defaultTestLoader.loadTestsFromTestCase(
        TestGEOFONMessageBuilder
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
        and result.testsRun == 9
    )

    print(
        "\nFINAL RESULT:",
        "PASS" if passed else "FAIL"
    )

    sys.exit(0 if passed else 1)
