import io
import sys
import unittest

from pathlib import Path
from types import SimpleNamespace
from contextlib import redirect_stdout
from unittest.mock import MagicMock, patch


# ==========================================
# IMPORT DSS MODULES
# ==========================================

ROOT_DIR = Path(__file__).resolve().parents[1]

DSS_DIR = ROOT_DIR / "services" / "dss"

sys.path.insert(0, str(ROOT_DIR))
sys.path.insert(0, str(DSS_DIR))

from services.dss import consumer as dss_consumer

from decision import make_decision


# ==========================================
# TEST DATA
# ==========================================

def create_message(
    amplitude=0.8,
    detected=True,
    method="amplitude_threshold"
):

    message = {
        "schema_version": "1.0",
        "event_type": "p_wave.result",
        "event_id": "DSSTEST-000001",
        "run_id": "DSSTEST",
        "sequence": 1,
        "station_id": "STA001",
        "timestamp": "2026-12-13T02:00:00Z",
        "latitude": 10.78,
        "longitude": 106.69,
        "amplitude": amplitude,
        "p_wave_detected": detected,
        "detection_method": method,
        "threshold": 0.5
    }

    if method == "classic_sta_lta":

        message.update({
            "threshold": 3.5,
            "max_sta_lta_ratio": (
                5.0 if detected else 2.0
            ),
            "sta_seconds": 0.5,
            "lta_seconds": 5.0,
            "trigger_index": (
                600 if detected else None
            ),
            "trigger_time_seconds": (
                6.0 if detected else None
            ),
            "sampling_rate": 100,
            "sample_count": 1000,
            "window_seconds": 10.0
        })

    return message


# ==========================================
# DSS REGRESSION TEST
# ==========================================

class TestDSSConsumer(unittest.TestCase):

    # --------------------------------------
    # TEST 01: NORMAL DECISION
    # --------------------------------------

    def test_01_normal_decision(self):

        message = create_message(
            amplitude=0.2,
            detected=False
        )

        self.assertIsNone(
            make_decision(message)
        )

    # --------------------------------------
    # TEST 02: LOW ALERT
    # --------------------------------------

    def test_02_low_alert(self):

        message = create_message(
            amplitude=0.5
        )

        alert = make_decision(message)

        self.assertEqual(
            alert["alert_level"],
            "LOW"
        )

        self.assertEqual(
            alert["alert_id"],
            "ALERT-DSSTEST-000001"
        )

    # --------------------------------------
    # TEST 03: MEDIUM ALERT
    # --------------------------------------

    def test_03_medium_alert(self):

        message = create_message(
            amplitude=0.7
        )

        alert = make_decision(message)

        self.assertEqual(
            alert["alert_level"],
            "MEDIUM"
        )

    # --------------------------------------
    # TEST 04: HIGH ALERT
    # --------------------------------------

    def test_04_high_alert(self):

        message = create_message(
            amplitude=0.9
        )

        alert = make_decision(message)

        self.assertEqual(
            alert["alert_level"],
            "HIGH"
        )

        self.assertEqual(
            alert["event_type"],
            "earthquake.alert"
        )

        self.assertTrue(
            alert["is_simulation"]
        )

    # --------------------------------------
    # TEST 05: LEGACY MESSAGE
    # --------------------------------------

    def test_05_legacy_message(self):

        message = create_message()

        del message["detection_method"]

        del message["threshold"]

        alert = make_decision(message)

        self.assertEqual(
            alert["detection_method"],
            "amplitude_threshold"
        )

        self.assertEqual(
            alert["detection_threshold"],
            0.5
        )

        self.assertEqual(
            alert["alert_level"],
            "MEDIUM"
        )

    # --------------------------------------
    # TEST 06: STA/LTA DETECTION
    # --------------------------------------

    def test_06_sta_lta_detection(self):

        message = create_message(
            amplitude=0.2,
            detected=True,
            method="classic_sta_lta"
        )

        alert = make_decision(message)

        self.assertEqual(
            alert["alert_level"],
            "LOW"
        )

        self.assertEqual(
            alert["detection_method"],
            "classic_sta_lta"
        )

        self.assertEqual(
            alert["detection_threshold"],
            3.5
        )

        metadata_fields = (
            "max_sta_lta_ratio",
            "sta_seconds",
            "lta_seconds",
            "trigger_index",
            "trigger_time_seconds",
            "sampling_rate",
            "sample_count",
            "window_seconds"
        )

        for field in metadata_fields:

            with self.subTest(field=field):

                self.assertEqual(
                    alert[field],
                    message[field]
                )

    # --------------------------------------
    # TEST 07: STA/LTA NO DETECTION
    # --------------------------------------

    def test_07_sta_lta_no_detection(self):

        message = create_message(
            amplitude=0.8,
            detected=False,
            method="classic_sta_lta"
        )

        self.assertIsNone(
            make_decision(message)
        )

    # --------------------------------------
    # TEST 08: MISSING REQUIRED FIELD
    # --------------------------------------

    def test_08_missing_required_field(self):

        message = create_message()

        del message["station_id"]

        with self.assertRaisesRegex(
            ValueError,
            "Message thieu truong: station_id"
        ):

            make_decision(message)

    # --------------------------------------
    # TEST 09: INCONSISTENT AMPLITUDE
    # --------------------------------------

    def test_09_inconsistent_amplitude(self):

        message = create_message(
            amplitude=0.8,
            detected=False
        )

        with self.assertRaisesRegex(
            ValueError,
            "Ket qua amplitude threshold khong nhat quan"
        ):

            make_decision(message)

    # --------------------------------------
    # TEST 10: INCONSISTENT STA/LTA
    # --------------------------------------

    def test_10_inconsistent_sta_lta(self):

        message = create_message(
            method="classic_sta_lta"
        )

        message["max_sta_lta_ratio"] = 2.0

        with self.assertRaisesRegex(
            ValueError,
            "Ket qua STA/LTA khong nhat quan"
        ):

            make_decision(message)

    # ======================================
    # MOCK CONSUMER EXECUTION
    # ======================================

    def run_consumer_case(
        self,
        message=None,
        failure_stage=None
    ):

        if message is None:
            message = create_message()

        actions = []

        consumer = MagicMock()

        producer = MagicMock()

        future = MagicMock()

        consumer.__iter__.return_value = iter([
            SimpleNamespace(value=message)
        ])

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
            dss_consumer,
            "KafkaConsumer",
            return_value=consumer
        ) as consumer_factory, patch.object(
            dss_consumer,
            "KafkaProducer",
            return_value=producer
        ) as producer_factory, redirect_stdout(output):

            try:

                dss_consumer.main()

            except Exception as exc:

                error = exc

        # Verify manual offset commit
        self.assertFalse(
            consumer_factory.call_args.kwargs[
                "enable_auto_commit"
            ]
        )

        # Verify producer configuration
        self.assertEqual(
            producer_factory.call_args.kwargs[
                "acks"
            ],
            "all"
        )

        # Verify resource cleanup
        consumer.close.assert_called_once()

        producer.close.assert_called_once()

        return {
            "actions": actions,
            "consumer": consumer,
            "producer": producer,
            "future": future,
            "error": error,
            "output": output.getvalue()
        }

    # --------------------------------------
    # TEST 11: NORMAL CONSUMER
    # --------------------------------------

    def test_11_normal_consumer(self):

        message = create_message(
            amplitude=0.2,
            detected=False
        )

        result = self.run_consumer_case(
            message=message
        )

        self.assertIsNone(
            result["error"]
        )

        self.assertEqual(
            result["actions"],
            ["commit"]
        )

        result["producer"].send.assert_not_called()

        result["future"].get.assert_not_called()

        result["consumer"].commit.assert_called_once()

        self.assertIn(
            "Decision: NORMAL",
            result["output"]
        )

    # --------------------------------------
    # TEST 12: SUCCESSFUL ALERT
    # --------------------------------------

    def test_12_successful_alert(self):

        configurations = (
            (0.5, "LOW"),
            (0.7, "MEDIUM"),
            (0.9, "HIGH")
        )

        for amplitude, expected_level in configurations:

            with self.subTest(level=expected_level):

                message = create_message(
                    amplitude=amplitude
                )

                result = self.run_consumer_case(
                    message=message
                )

                self.assertIsNone(
                    result["error"]
                )

                self.assertEqual(
                    result["actions"],
                    ["send", "ack", "commit"]
                )

                result["producer"].send.assert_called_once()

                result["future"].get.assert_called_once_with(
                    timeout=10
                )

                result["consumer"].commit.assert_called_once()

                sent_call = result[
                    "producer"
                ].send.call_args

                self.assertEqual(
                    sent_call.args[0],
                    dss_consumer.OUTPUT_TOPIC
                )

                alert = sent_call.kwargs["value"]

                self.assertEqual(
                    alert["alert_level"],
                    expected_level
                )

                self.assertEqual(
                    alert["event_id"],
                    message["event_id"]
                )

                self.assertEqual(
                    alert["alert_id"],
                    "ALERT-DSSTEST-000001"
                )

                self.assertIn(
                    f"Level: {expected_level}",
                    result["output"]
                )

    # --------------------------------------
    # TEST 13: INVALID CONSUMER MESSAGE
    # --------------------------------------

    def test_13_invalid_consumer_message(self):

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

        result["producer"].send.assert_not_called()

        result["consumer"].commit.assert_not_called()

    # --------------------------------------
    # TEST 14: SEND FAILURE
    # --------------------------------------

    def test_14_send_failure(self):

        result = self.run_consumer_case(
            failure_stage="send"
        )

        self.assertIsInstance(
            result["error"],
            RuntimeError
        )

        self.assertEqual(
            result["actions"],
            ["send"]
        )

        result["future"].get.assert_not_called()

        result["consumer"].commit.assert_not_called()

    # --------------------------------------
    # TEST 15: ACK FAILURE
    # --------------------------------------

    def test_15_ack_failure(self):

        result = self.run_consumer_case(
            failure_stage="ack"
        )

        self.assertIsInstance(
            result["error"],
            RuntimeError
        )

        self.assertEqual(
            result["actions"],
            ["send", "ack"]
        )

        result["consumer"].commit.assert_not_called()

    # --------------------------------------
    # TEST 16: COMMIT FAILURE
    # --------------------------------------

    def test_16_commit_failure(self):

        for detected, amplitude in (
            (True, 0.8),
            (False, 0.2)
        ):

            with self.subTest(detected=detected):

                message = create_message(
                    amplitude=amplitude,
                    detected=detected
                )

                result = self.run_consumer_case(
                    message=message,
                    failure_stage="commit"
                )

                self.assertIsInstance(
                    result["error"],
                    RuntimeError
                )

                expected_actions = (
                    ["send", "ack", "commit"]
                    if detected
                    else ["commit"]
                )

                self.assertEqual(
                    result["actions"],
                    expected_actions
                )

                result["consumer"].commit.assert_called_once()

                self.assertNotIn(
                    "Alert:",
                    result["output"]
                )

                self.assertNotIn(
                    "Decision: NORMAL",
                    result["output"]
                )

                if not detected:

                    result["producer"].send.assert_not_called()


if __name__ == "__main__":

    unittest.main(verbosity=2)