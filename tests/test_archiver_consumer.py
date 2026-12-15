import io
import json
import sys
import tempfile
import unittest

from pathlib import Path
from types import SimpleNamespace
from contextlib import redirect_stdout
from unittest.mock import MagicMock, patch


# ==========================================
# IMPORT ARCHIVER MODULES
# ==========================================

ROOT_DIR = Path(__file__).resolve().parents[1]

ARCHIVER_DIR = ROOT_DIR / "services" / "archiver"

sys.path.insert(0, str(ROOT_DIR))
sys.path.insert(0, str(ARCHIVER_DIR))

from services.archiver import consumer as archiver_consumer

import storage_writer

from archiver import (
    archive_event,
    create_archive_confirmation
)


# ==========================================
# TEST DATA
# ==========================================

def create_message(
    sequence=1,
    waveform=False
):

    message = {
        "schema_version": "1.0",
        "event_type": "seismic.raw",
        "event_id": f"ARCHIVERTEST-{sequence:06d}",
        "run_id": "ARCHIVERTEST",
        "sequence": sequence,
        "station_id": "STA001",
        "timestamp": "2026-12-13T02:00:00Z",
        "latitude": 10.78,
        "longitude": 106.69,
        "amplitude": 0.8,
        "sampling_rate": 100,
        "channel": "HHZ",
        "data_source": "simulation"
    }

    if waveform:

        message.update({
            "waveform": [
                0.01,
                0.02,
                0.8,
                -0.4,
                0.03
            ],
            "sample_count": 5,
            "window_seconds": 0.05,
            "signal_type": "p_wave"
        })

    return message


# ==========================================
# ARCHIVER REGRESSION TEST
# ==========================================

class TestArchiverConsumer(unittest.TestCase):

    # --------------------------------------
    # TEST 01: AMPLITUDE MESSAGE
    # --------------------------------------

    def test_01_amplitude_message(self):

        message = create_message()

        event = archive_event(message)

        self.assertEqual(
            event["event_id"],
            message["event_id"]
        )

        self.assertEqual(
            event["event_type"],
            "archive.event"
        )

        self.assertEqual(
            event["amplitude"],
            0.8
        )

        self.assertNotIn(
            "waveform",
            event
        )

        self.assertIn(
            "archived_at",
            event
        )

        confirmation = create_archive_confirmation(
            event,
            "test_storage.jsonl"
        )

        self.assertEqual(
            confirmation["storage_status"],
            "SAVED"
        )

        self.assertFalse(
            confirmation["waveform_stored"]
        )

    # --------------------------------------
    # TEST 02: WAVEFORM MESSAGE
    # --------------------------------------

    def test_02_waveform_message(self):

        message = create_message(
            waveform=True
        )

        event = archive_event(message)

        self.assertEqual(
            event["waveform"],
            message["waveform"]
        )

        self.assertEqual(
            event["sample_count"],
            5
        )

        self.assertEqual(
            event["sampling_rate"],
            100
        )

        self.assertAlmostEqual(
            event["window_seconds"],
            0.05
        )

        confirmation = create_archive_confirmation(
            event,
            "test_storage.jsonl"
        )

        self.assertNotIn(
            "waveform",
            confirmation
        )

        self.assertTrue(
            confirmation["waveform_stored"]
        )

        self.assertEqual(
            confirmation["storage_file"],
            "test_storage.jsonl"
        )

    # --------------------------------------
    # TEST 03: SINGLE JSONL STORAGE
    # --------------------------------------

    def test_03_single_jsonl_storage(self):

        event = archive_event(
            create_message(waveform=True)
        )

        with tempfile.TemporaryDirectory() as temp:

            with patch.object(
                storage_writer,
                "STORAGE_DIR",
                Path(temp)
            ), patch.object(
                storage_writer,
                "WORKER_ID",
                "unit_test_worker"
            ):

                path = Path(
                    storage_writer.save_event(event)
                )

                self.assertTrue(path.exists())

                self.assertEqual(
                    path.parent,
                    Path(temp)
                )

                self.assertTrue(
                    path.name.endswith(
                        "_unit_test_worker.jsonl"
                    )
                )

                lines = path.read_text(
                    encoding="utf-8"
                ).splitlines()

                self.assertEqual(
                    len(lines),
                    1
                )

                saved_event = json.loads(
                    lines[0]
                )

                self.assertEqual(
                    saved_event,
                    event
                )

    # --------------------------------------
    # TEST 04: MULTIPLE JSONL EVENTS
    # --------------------------------------

    def test_04_multiple_jsonl_events(self):

        events = [
            archive_event(
                create_message(
                    sequence=i,
                    waveform=True
                )
            )
            for i in range(1, 4)
        ]

        with tempfile.TemporaryDirectory() as temp:

            with patch.object(
                storage_writer,
                "STORAGE_DIR",
                Path(temp)
            ), patch.object(
                storage_writer,
                "WORKER_ID",
                "unit_test_worker"
            ):

                path = Path(
                    storage_writer.save_events(
                        events[:2]
                    )
                )

                second_path = Path(
                    storage_writer.save_event(
                        events[2]
                    )
                )

                self.assertEqual(
                    path,
                    second_path
                )

                records = [
                    json.loads(line)
                    for line in path.read_text(
                        encoding="utf-8"
                    ).splitlines()
                ]

                self.assertEqual(
                    len(records),
                    3
                )

                self.assertEqual(
                    records,
                    events
                )

                self.assertEqual(
                    len({
                        record["event_id"]
                        for record in records
                    }),
                    3
                )

    # --------------------------------------
    # TEST 05: MISSING REQUIRED FIELD
    # --------------------------------------

    def test_05_missing_required_field(self):

        message = create_message()

        del message["station_id"]

        with self.assertRaisesRegex(
            ValueError,
            "Message thieu truong: station_id"
        ):

            archive_event(message)

    # --------------------------------------
    # TEST 06: INVALID WAVEFORM
    # --------------------------------------

    def test_06_invalid_waveform(self):

        message = create_message(
            waveform=True
        )

        message["sample_count"] = 999

        with self.assertRaisesRegex(
            ValueError,
            "Sample count khong khop waveform"
        ):

            archive_event(message)

    # ======================================
    # MOCK CONSUMER EXECUTION
    # ======================================

    def run_consumer_case(
        self,
        message=None,
        failure_stage=None
    ):

        if message is None:
            message = create_message(
                waveform=True
            )

        actions = []

        consumer = MagicMock()

        producer = MagicMock()

        future = MagicMock()

        consumer.__iter__.return_value = iter([
            SimpleNamespace(value=message)
        ])

        def fake_save(event):

            actions.append("save")

            if failure_stage == "save":
                raise OSError(
                    "Simulated storage failure"
                )

            return "mock_storage.jsonl"

        def fake_send(topic, value):

            actions.append("send")

            if failure_stage == "send":
                raise RuntimeError(
                    "Simulated send failure"
                )

            return future

        def fake_ack(timeout):

            actions.append("ack")

            if failure_stage == "ack":
                raise RuntimeError(
                    "Simulated ACK failure"
                )

            return None

        def fake_commit():

            actions.append("commit")

            if failure_stage == "commit":
                raise RuntimeError(
                    "Simulated commit failure"
                )

        producer.send.side_effect = fake_send

        future.get.side_effect = fake_ack

        consumer.commit.side_effect = fake_commit

        output = io.StringIO()

        error = None

        with patch.object(
            archiver_consumer,
            "KafkaConsumer",
            return_value=consumer
        ) as consumer_factory, patch.object(
            archiver_consumer,
            "KafkaProducer",
            return_value=producer
        ), patch.object(
            archiver_consumer,
            "save_event",
            side_effect=fake_save
        ) as save_mock, redirect_stdout(output):

            try:

                archiver_consumer.main()

            except Exception as exc:

                error = exc

        # Consumer must use manual commit
        self.assertFalse(
            consumer_factory.call_args.kwargs[
                "enable_auto_commit"
            ]
        )

        # Resources must be closed
        consumer.close.assert_called_once()

        producer.close.assert_called_once()

        return {
            "actions": actions,
            "consumer": consumer,
            "producer": producer,
            "future": future,
            "save_mock": save_mock,
            "error": error,
            "output": output.getvalue()
        }

    # --------------------------------------
    # TEST 07: SUCCESSFUL CONSUMER
    # --------------------------------------

    def test_07_successful_consumer(self):

        result = self.run_consumer_case()

        self.assertIsNone(
            result["error"]
        )

        self.assertEqual(
            result["actions"],
            ["save", "send", "ack", "commit"]
        )

        result["save_mock"].assert_called_once()

        result["consumer"].commit.assert_called_once()

        result["producer"].send.assert_called_once()

        result["future"].get.assert_called_once_with(
            timeout=10
        )

        sent_call = result[
            "producer"
        ].send.call_args

        self.assertEqual(
            sent_call.args[0],
            archiver_consumer.OUTPUT_TOPIC
        )

        confirmation = sent_call.kwargs["value"]

        self.assertEqual(
            confirmation["event_id"],
            "ARCHIVERTEST-000001"
        )

        self.assertEqual(
            confirmation["storage_status"],
            "SAVED"
        )

        self.assertTrue(
            confirmation["waveform_stored"]
        )

        self.assertNotIn(
            "waveform",
            confirmation
        )

        self.assertIn(
            "Archived: ARCHIVERTEST-000001",
            result["output"]
        )

    # --------------------------------------
    # TEST 08: INVALID CONSUMER MESSAGE
    # --------------------------------------

    def test_08_invalid_consumer_message(self):

        message = create_message()

        del message["station_id"]

        result = self.run_consumer_case(
            message=message
        )

        self.assertIsInstance(
            result["error"],
            ValueError
        )

        self.assertEqual(
            result["actions"],
            []
        )

        result["save_mock"].assert_not_called()

        result["producer"].send.assert_not_called()

        result["consumer"].commit.assert_not_called()

    # --------------------------------------
    # TEST 09: STORAGE FAILURE
    # --------------------------------------

    def test_09_storage_failure(self):

        result = self.run_consumer_case(
            failure_stage="save"
        )

        self.assertIsInstance(
            result["error"],
            OSError
        )

        self.assertEqual(
            result["actions"],
            ["save"]
        )

        result["producer"].send.assert_not_called()

        result["consumer"].commit.assert_not_called()

    # --------------------------------------
    # TEST 10: SEND FAILURE
    # --------------------------------------

    def test_10_send_failure(self):

        result = self.run_consumer_case(
            failure_stage="send"
        )

        self.assertIsInstance(
            result["error"],
            RuntimeError
        )

        self.assertEqual(
            result["actions"],
            ["save", "send"]
        )

        result["future"].get.assert_not_called()

        result["consumer"].commit.assert_not_called()

    # --------------------------------------
    # TEST 11: ACK FAILURE
    # --------------------------------------

    def test_11_ack_failure(self):

        result = self.run_consumer_case(
            failure_stage="ack"
        )

        self.assertIsInstance(
            result["error"],
            RuntimeError
        )

        self.assertEqual(
            result["actions"],
            ["save", "send", "ack"]
        )

        result["consumer"].commit.assert_not_called()

    # --------------------------------------
    # TEST 12: COMMIT FAILURE
    # --------------------------------------

    def test_12_commit_failure(self):

        result = self.run_consumer_case(
            failure_stage="commit"
        )

        self.assertIsInstance(
            result["error"],
            RuntimeError
        )

        self.assertEqual(
            result["actions"],
            ["save", "send", "ack", "commit"]
        )

        result["consumer"].commit.assert_called_once()

        self.assertNotIn(
            "Archived:",
            result["output"]
        )


if __name__ == "__main__":

    unittest.main(verbosity=2)