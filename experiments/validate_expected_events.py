import argparse
import csv
import json
import sys
from pathlib import Path

from experiments.offset_storage_statistics import (
    collect_storage_statistics,
    validate_output_directory,
    validate_statistics_consistency,
)

from experiments.validate_offset_storage import (
    is_strict_run_id,
    is_valid_sequence,
)


def load_expected_events(csv_path, target_run_id):
    if not is_strict_run_id(target_run_id):
        raise ValueError("Invalid target Run ID")

    expected_ids = set()

    with Path(csv_path).open(
        "r",
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.DictReader(file)

        required = {"event_id", "run_id", "sequence"}

        if not required.issubset(reader.fieldnames or []):
            raise ValueError("Missing required CSV columns")

        if len(reader.fieldnames) != len(set(reader.fieldnames)):
            raise ValueError("Duplicate CSV columns")

        for row in reader:
            line = reader.line_num

            if None in row or any(v is None for v in row.values()):
                raise ValueError(f"Invalid CSV row at line {line}")

            event_id = row["event_id"]
            run_id = row["run_id"]

            if run_id != target_run_id:
                raise ValueError(f"Unexpected Run ID at line {line}")

            try:
                sequence = int(row["sequence"])
            except (ValueError, TypeError):
                raise ValueError(
                    f"Invalid sequence at line {line}"
                ) from None

            if not is_valid_sequence(sequence):
                raise ValueError(f"Invalid sequence at line {line}")

            expected_id = f"{run_id}-{sequence:06d}"

            if event_id != expected_id:
                raise ValueError(f"Invalid Event ID at line {line}")

            if event_id in expected_ids:
                raise ValueError(f"Duplicate expected ID: {event_id}")

            expected_ids.add(event_id)

    return expected_ids


def compare_expected_events(expected_ids, statistics):
    validate_statistics_consistency(statistics)

    expected_ids = set(expected_ids)

    actual_ids = set(statistics.event_id_counts)

    matched = expected_ids & actual_ids
    missing = expected_ids - actual_ids
    unexpected = actual_ids - expected_ids

    duplicates = {
        event_id: count
        for event_id, count
        in sorted(statistics.event_id_counts.items())
        if count > 1
    }

    duplicate_records = sum(
        count - 1 for count in duplicates.values()
    )

    schema_valid_ids = {
        event_id
        for event_id in expected_ids
        if statistics.valid_event_id_counts.get(event_id, 0) > 0
    }

    expected_count = len(expected_ids)

    if expected_count > 0:
        completeness = len(matched) / expected_count * 100
        message_loss = len(missing) / expected_count * 100

        schema_valid_completeness = (
            len(schema_valid_ids) / expected_count * 100
        )
    else:
        completeness = None
        message_loss = None
        schema_valid_completeness = None

    passed = (
        statistics.scan_complete
        and not missing
        and not duplicates
        and not unexpected
        and statistics.in_scope_invalid_records == 0
        and statistics.unattributed_invalid_records == 0
        and statistics.records_without_event_id == 0
    )

    return {
        "schema_version": "1.0",
        "source": "storage_events",
        "run_id": statistics.target_run_id,
        "validation_scope": "identity_and_schema_only",

        "expected_records": expected_count,
        "actual_records": statistics.in_scope_records,
        "unique_event_ids": len(actual_ids),

        "matched_event_ids": len(matched),
        "missing_event_ids": len(missing),
        "duplicate_event_ids": len(duplicates),
        "duplicate_records": duplicate_records,
        "unexpected_event_ids": len(unexpected),

        "invalid_records": statistics.in_scope_invalid_records,
        "records_without_event_id": (
            statistics.records_without_event_id
        ),

        "schema_valid_expected_event_ids": len(schema_valid_ids),

        "completeness_percent": completeness,
        "message_loss_percent": message_loss,
        "schema_valid_completeness_percent": (
            schema_valid_completeness
        ),

        "payload_mismatch_records": None,
        "valid_expected_event_ids": None,
        "valid_completeness_percent": None,

        "scan_complete": statistics.scan_complete,

        "identity_schema_status": "PASS" if passed else "FAIL",

        "details": {
            "missing_ids": sorted(missing),
            "duplicate_ids": duplicates,
            "unexpected_ids": sorted(unexpected),
            "invalid_event_id_counts": dict(
                sorted(statistics.invalid_event_id_counts.items())
            ),
        },

        "diagnostics": {
            "unattributed_invalid_records": (
                statistics.unattributed_invalid_records
            ),
            "excluded_other_run_records": (
                statistics.excluded_records
            ),
            "file_error_count": statistics.file_error_count,
            "error_rule_counts": dict(
                sorted(statistics.error_rule_counts.items())
            ),
            "file_error_rule_counts": dict(
                sorted(statistics.file_error_rule_counts.items())
            ),
        },
    }


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Compare expected events with JSONL storage",
        allow_abbrev=False
    )

    parser.add_argument("--expected-csv", required=True, type=Path)
    parser.add_argument("--storage-dir", required=True, type=Path)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--output-dir", required=True, type=Path)

    parser.add_argument(
        "--expected-count",
        required=True,
        type=int,
        help="Independently established expected event count"
    )

    args = parser.parse_args(argv)

    if not is_strict_run_id(args.run_id):
        parser.error("Invalid Run ID")

    if args.expected_count < 0:
        parser.error("Expected count cannot be negative")

    try:
        output_dir = validate_output_directory(
            args.storage_dir,
            args.output_dir
        )

        expected_ids = load_expected_events(
            args.expected_csv,
            args.run_id
        )

        if len(expected_ids) != args.expected_count:
            raise ValueError(
                "Expected CSV count does not match expected-count"
            )

        statistics = collect_storage_statistics(
            args.storage_dir,
            args.run_id
        )

        report = compare_expected_events(
            expected_ids,
            statistics
        )

        output_dir.mkdir(parents=True, exist_ok=False)

        output_file = output_dir / "expected_event_validation.json"

        with output_file.open("x", encoding="utf-8") as file:
            json.dump(
                report,
                file,
                ensure_ascii=False,
                indent=2,
                allow_nan=False
            )
            file.write("\n")

        print("=" * 60)
        print("EEWS - EXPECTED EVENT VALIDATION")
        print("=" * 60)

        fields = (
            "run_id",
            "expected_records",
            "actual_records",
            "matched_event_ids",
            "missing_event_ids",
            "duplicate_event_ids",
            "duplicate_records",
            "unexpected_event_ids",
            "invalid_records",
            "completeness_percent",
            "message_loss_percent",
            "scan_complete",
            "identity_schema_status",
        )

        for field in fields:
            print(f"{field}: {report[field]}")

        print("Report:", output_file)
        print("Payload integrity: NOT CHECKED")

        if not statistics.scan_complete:
            return 3

        if report["identity_schema_status"] == "FAIL":
            return 4

        return 0

    except Exception as error:
        print(
            f"ERROR: {type(error).__name__}: {error}",
            file=sys.stderr
        )
        return 1


if __name__ == "__main__":
    sys.exit(main())