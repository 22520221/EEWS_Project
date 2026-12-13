
import sys
import unittest

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock


# ==========================================
# PROJECT PATH
# ==========================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(PROJECT_ROOT))


from services.p_wave_detector.consumer import (
    process_kafka_batch,
    validate_batch_results,
    OUTPUT_TOPIC
)

from services.p_wave_detector.parallel_processor import (
    ParallelProcessor
)

from data_provider.signal_generator import (
    generate_waveform
)


# ==========================================
# CREATE TEST DATA
# ==========================================

def create_records():

    records = []

    for index in range(6):

        sequence = index + 1

        partition = index % 3

        offset = (
            (partition + 1) * 100
            + index // 3
        )

        is_p_wave = sequence % 2 == 1

        message = {
            "schema_version": "1.0",
            "event_type": "seismic.raw",
            "event_id": f"BATCHTEST-{sequence:06d}",
            "run_id": "BATCHTEST",
            "sequence": sequence,
            "station_id": "STA001",
            "timestamp": "2026-12-12T00:00:00Z",
            "latitude": 10.772,
            "longitude": 106.698,
            "amplitude": 0.8 if is_p_wave else 0.2
        }

        # Ket hop waveform va amplitude
        if sequence <= 4:

            signal = generate_waveform(
                signal_type=(
                    "p_wave" if is_p_wave else "noise"
                ),
                sampling_rate=100,
                window_seconds=10,
                peak_amplitude=0.8,
                seed=42
            )

            message.update(signal)

        record = SimpleNamespace(
            topic="seismic_raw",
            partition=partition,
            offset=offset,
            value=message
        )

        records.append(record)

    return records


# ==========================================
# TEST KAFKA BATCH
# ==========================================

class TestDetectorConsumerBatch(unittest.TestCase):

    def setUp(self):

        self.records = create_records()

        self.consumer = Mock()

        self.producer = Mock()

        self.processor = ParallelProcessor(
            mode="sequential"
        )

        self.actions = []

        self.sent_results = []

        self.addCleanup(
            self.processor.close
        )

        self.producer.send.side_effect = (
            self.mock_send
        )

        self.consumer.commit.side_effect = (
            self.mock_commit
        )

    # ======================================
    # MOCK KAFKA PRODUCER
    # ======================================

    def mock_send(self, topic, value):

        self.assertEqual(
            topic,
            OUTPUT_TOPIC
        )

        event_id = value["event_id"]

        self.actions.append(
            ("send", event_id)
        )

        self.sent_results.append(value)

        future = Mock()

        def acknowledge(timeout=None):

            self.actions.append(
                ("ack", event_id)
            )

            return SimpleNamespace(
                topic=topic,
                partition=0,
                offset=0
            )

        future.get.side_effect = acknowledge

        return future

    # ======================================
    # MOCK KAFKA COMMIT
    # ======================================

    def mock_commit(self, offsets=None):

        self.actions.append(
            ("commit", offsets)
        )

    # ======================================
    # VALIDATE SUCCESSFUL BATCH
    # ======================================

    def verify_success(self, processor):

        count = process_kafka_batch(
            self.consumer,
            self.producer,
            processor,
            self.records
        )

        self.assertEqual(count, 6)

        self.assertEqual(
            self.producer.send.call_count,
            6
        )

        self.consumer.commit.assert_called_once()

        # Kiem tra thu tu Publish -> ACK -> Commit
        action_types = [
            action[0]
            for action in self.actions
        ]

        self.assertEqual(
            action_types,
            ["send"] * 6
            + ["ack"] * 6
            + ["commit"]
        )

        # Kiem tra Event ID
        expected_ids = [
            record.value["event_id"]
            for record in self.records
        ]

        actual_ids = [
            result["event_id"]
            for result in self.sent_results
        ]

        self.assertEqual(
            actual_ids,
            expected_ids
        )

        self.assertEqual(
            len(set(actual_ids)),
            6
        )

        # Kiem tra ket qua phat hien
        decisions = [
            result["p_wave_detected"]
            for result in self.sent_results
        ]

        self.assertEqual(
            decisions,
            [True, False, True, False, True, False]
        )

        # Kiem tra commit offset
        committed = (
            self.consumer.commit.call_args
            .kwargs["offsets"]
        )

        actual_offsets = {
            partition.partition: offset.offset
            for partition, offset in committed.items()
        }

        self.assertEqual(
            actual_offsets,
            {
                0: 102,
                1: 202,
                2: 302
            }
        )

    # ======================================
    # TEST 01: SUCCESSFUL SEQUENTIAL BATCH
    # ======================================

    def test_01_successful_batch(self):

        self.verify_success(
            self.processor
        )

    # ======================================
    # TEST 02: EMPTY BATCH
    # ======================================

    def test_02_empty_batch(self):

        count = process_kafka_batch(
            self.consumer,
            self.producer,
            self.processor,
            []
        )

        self.assertEqual(count, 0)

        self.producer.send.assert_not_called()

        self.consumer.commit.assert_not_called()

    # ======================================
    # TEST 03: COMPUTATION FAILURE
    # ======================================

    def test_03_computation_failure(self):

        self.records[0].value["amplitude"] = -1

        with self.assertRaises(ValueError):

            process_kafka_batch(
                self.consumer,
                self.producer,
                self.processor,
                self.records
            )

        self.producer.send.assert_not_called()

        self.consumer.commit.assert_not_called()

    # ======================================
    # TEST 04: MISSING RESULTS
    # ======================================

    def test_04_missing_results(self):

        processor = Mock()

        processor.process_batch.return_value = []

        with self.assertRaisesRegex(
            RuntimeError,
            "So luong ket qua khong khop batch"
        ):

            process_kafka_batch(
                self.consumer,
                self.producer,
                processor,
                self.records
            )

        self.producer.send.assert_not_called()

        self.consumer.commit.assert_not_called()

    # ======================================
    # TEST 05: INCORRECT EVENT ORDER
    # ======================================

    def test_05_wrong_event_order(self):

        messages = [
            record.value
            for record in self.records
        ]

        results = self.processor.process_batch(
            messages
        )

        # Kiem tra truong hop hop le
        validate_batch_results(
            self.records,
            results
        )

        # Co y dao thu tu ket qua
        results[0], results[1] = (
            results[1],
            results[0]
        )

        processor = Mock()

        processor.process_batch.return_value = results

        with self.assertRaisesRegex(
            RuntimeError,
            "Event ID khong khop"
        ):

            process_kafka_batch(
                self.consumer,
                self.producer,
                processor,
                self.records
            )

        self.producer.send.assert_not_called()

        self.consumer.commit.assert_not_called()

    # ======================================
    # TEST 06: PRODUCER SEND FAILURE
    # ======================================

    def test_06_send_failure(self):

        original_send = self.mock_send

        def failing_send(topic, value):

            if value["sequence"] == 3:

                raise RuntimeError(
                    "Simulated send failure"
                )

            return original_send(
                topic,
                value
            )

        self.producer.send.side_effect = failing_send

        with self.assertRaisesRegex(
            RuntimeError,
            "Simulated send failure"
        ):

            process_kafka_batch(
                self.consumer,
                self.producer,
                self.processor,
                self.records
            )

        self.assertEqual(
            self.producer.send.call_count,
            3
        )

        self.consumer.commit.assert_not_called()

    # ======================================
    # TEST 07: ACK FAILURE
    # ======================================

    def test_07_ack_failure(self):

        original_send = self.mock_send

        def send_with_failed_ack(topic, value):

            future = original_send(
                topic,
                value
            )

            if value["sequence"] == 3:

                future.get.side_effect = (
                    TimeoutError(
                        "Simulated ACK timeout"
                    )
                )

            return future

        self.producer.send.side_effect = (
            send_with_failed_ack
        )

        with self.assertRaisesRegex(
            TimeoutError,
            "Simulated ACK timeout"
        ):

            process_kafka_batch(
                self.consumer,
                self.producer,
                self.processor,
                self.records
            )

        self.assertEqual(
            self.producer.send.call_count,
            6
        )

        self.consumer.commit.assert_not_called()

    # ======================================
    # TEST 08: COMMIT FAILURE
    # ======================================

    def test_08_commit_failure(self):

        self.consumer.commit.side_effect = (
            RuntimeError(
                "Simulated commit failure"
            )
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "Simulated commit failure"
        ):

            process_kafka_batch(
                self.consumer,
                self.producer,
                self.processor,
                self.records
            )

        self.assertEqual(
            self.producer.send.call_count,
            6
        )

        self.consumer.commit.assert_called_once()

        self.assertEqual(
            [action[0] for action in self.actions],
            ["send"] * 6 + ["ack"] * 6
        )

    # ======================================
    # TEST 09: MULTIPROCESSING 2 WORKERS
    # ======================================

    def test_09_multiprocessing_2_workers(self):

        processor = ParallelProcessor(
            mode="multiprocessing",
            workers=2,
            start_method="spawn"
        )

        self.addCleanup(processor.close)

        self.verify_success(processor)

    # ======================================
    # TEST 10: MULTIPROCESSING 4 WORKERS
    # ======================================

    def test_10_multiprocessing_4_workers(self):

        processor = ParallelProcessor(
            mode="multiprocessing",
            workers=4,
            start_method="spawn"
        )

        self.addCleanup(processor.close)

        self.verify_success(processor)


# ==========================================
# RUN TESTS
# ==========================================

if __name__ == "__main__":

    unittest.main(verbosity=2)
