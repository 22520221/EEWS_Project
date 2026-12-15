import json
import sys

from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1])
)

from experiments.validate_offset_storage import (
    iter_validation_results,
    RecordValidationResult,
)

from experiments.offset_storage_statistics import (
    MessageStatistics,
    update_event_statistics,
    update_run_statistics,
)


TARGET_RUN_ID = "A7F29C10"
OTHER_RUN_ID = "B8E39D20"


def make_record(run_id, sequence, amplitude=0.8):
    return {
        "schema_version": "1.0",
        "event_type": "archive.event",
        "event_id": f"{run_id}-{sequence:06d}",
        "run_id": run_id,
        "sequence": sequence,
        "station_id": "STA001",
        "timestamp": "2026-12-12T10:00:00Z",
        "latitude": 10.772,
        "longitude": 106.698,
        "amplitude": amplitude,
        "sampling_rate": 100,
        "channel": "HHZ",
        "data_source": "simulation",
        "archived_at": "2026-12-12T10:00:01Z"
    }


def write_records(path, records):
    with path.open("w", encoding="utf-8") as file:
        for record in records:
            file.write(
                json.dumps(record, allow_nan=False)
                + "\n"
            )


def main():
    stats = MessageStatistics(TARGET_RUN_ID)

    with TemporaryDirectory() as directory:
        root = Path(directory)

        missing_id = make_record(TARGET_RUN_ID, 4)
        del missing_id["event_id"]

        write_records(
            root / "worker01.jsonl",
            [
                make_record(TARGET_RUN_ID, 1),
                make_record(TARGET_RUN_ID, 2),
                make_record(OTHER_RUN_ID, 1),
            ]
        )

        write_records(
            root / "worker02.jsonl",
            [
                make_record(TARGET_RUN_ID, 1),
                make_record(TARGET_RUN_ID, 3, -1),
                missing_id,
            ]
        )

        with (root / "worker02.jsonl").open(
            "a",
            encoding="utf-8"
        ) as file:
            file.write("{invalid json}\n")

        before = {
            path.name: path.read_bytes()
            for path in root.glob("*.jsonl")
        }

        processed = 0

        for result in iter_validation_results(
            root,
            TARGET_RUN_ID
        ):
            assert isinstance(
                result,
                RecordValidationResult
            )

            processed += 1

            update_event_statistics(stats, result)

            update_run_statistics(stats, result)

        after = {
            path.name: path.read_bytes()
            for path in root.glob("*.jsonl")
        }

        assert before == after

        assert processed == 7

        assert stats.event_id_counts == {
            TARGET_RUN_ID + "-000001": 2,
            TARGET_RUN_ID + "-000002": 1,
            TARGET_RUN_ID + "-000003": 1,
        }

        assert stats.valid_event_id_counts == {
            TARGET_RUN_ID + "-000001": 2,
            TARGET_RUN_ID + "-000002": 1,
        }

        assert stats.invalid_event_id_counts == {
            TARGET_RUN_ID + "-000003": 1,
        }

        assert stats.unique_event_ids == 3
        assert stats.records_with_event_id == 4
        assert stats.records_without_event_id == 1

        print("Physical records:", processed)
        print("Unique Event IDs:", stats.unique_event_ids)
        print("Records with Event ID:", stats.records_with_event_id)
        print("Records without Event ID:", stats.records_without_event_id)
        print("Event ID counts:", dict(stats.event_id_counts))
        print("Valid Event ID counts:", dict(stats.valid_event_id_counts))
        print("Invalid Event ID counts:", dict(stats.invalid_event_id_counts))

        assert stats.run_id_counts == {
            TARGET_RUN_ID: 5,
            OTHER_RUN_ID: 1,
        }

        assert stats.excluded_run_id_counts == {
            OTHER_RUN_ID: 1,
        }

        assert stats.unique_run_ids == 2

        assert stats.records_without_run_id == 1

        assert (
            sum(stats.run_id_counts.values())
            + stats.records_without_run_id
        ) == processed

        print("Target Run ID:", stats.target_run_id)

        print(
            "Run ID counts:",
            dict(stats.run_id_counts)
        )

        print(
            "Excluded Run ID counts:",
            dict(stats.excluded_run_id_counts)
        )

        print(
            "Unique Run IDs:",
            stats.unique_run_ids
        )

        print(
            "Records without Run ID:",
            stats.records_without_run_id
        )

        print("Run count consistency: PASS")
        print("Run statistics integration: PASS")
        print("Fixture preservation: PASS")

    assert not root.exists()

    print("Temporary storage cleanup: PASS")
    print("Event statistics integration: PASS")


if __name__ == "__main__":
    main()