from collections import Counter
from dataclasses import dataclass, field

import argparse
import csv
import json
import shutil
import sys

from pathlib import Path

from experiments.validate_offset_storage import (
    CLASS_VALID,
    CLASS_INVALID,
    CLASS_EXCLUDED,
    SCOPE_IN,
    SCOPE_OTHER,
    SCOPE_UNRESOLVED,
    RecordValidationResult,
    FileValidationResult,
    iter_validation_results,
    is_non_empty_string,
    is_strict_run_id
)

@dataclass
class MessageStatistics:
    target_run_id: str

    # Group A - Overall statistics
    in_scope_records: int = 0
    excluded_records: int = 0
    unresolved_records: int = 0
    file_error_count: int = 0

    # Group B - Event ID statistics
    event_id_counts: Counter[str] = field(
        default_factory=Counter
    )

    valid_event_id_counts: Counter[str] = field(
        default_factory=Counter
    )

    invalid_event_id_counts: Counter[str] = field(
        default_factory=Counter
    )

    records_without_event_id: int = 0

    # Group C - Run ID statistics
    run_id_counts: Counter[str] = field(
        default_factory=Counter
    )

    excluded_run_id_counts: Counter[str] = field(
        default_factory=Counter
    )

    records_without_run_id: int = 0

    # Group D - Validation statistics
    valid_records: int = 0
    in_scope_invalid_records: int = 0
    unattributed_invalid_records: int = 0
    records_with_warnings: int = 0
    warning_count: int = 0

    error_rule_counts: Counter[str] = field(
        default_factory=Counter
    )

    file_error_rule_counts: Counter[str] = field(
        default_factory=Counter
    )

    # Group E - File statistics
    file_record_counts: Counter[str] = field(
        default_factory=Counter
    )

    file_error_counts: Counter[str] = field(
        default_factory=Counter
    )

    # Scan lifecycle
    scan_finished: bool = False

    def __post_init__(self):
        if not is_strict_run_id(self.target_run_id):
            raise ValueError("Invalid target Run ID")

    @property
    def total_records(self):
        return (
            self.in_scope_records
            + self.excluded_records
            + self.unresolved_records
        )

    @property
    def unique_event_ids(self):
        return len(self.event_id_counts)

    @property
    def records_with_event_id(self):
        return sum(self.event_id_counts.values())

    @property
    def unique_run_ids(self):
        return len(self.run_id_counts)

    @property
    def invalid_records(self):
        return (
            self.in_scope_invalid_records
            + self.unattributed_invalid_records
        )

    @property
    def files_with_records(self):
        return len(self.file_record_counts)

    @property
    def scan_complete(self):
        return (
            self.scan_finished
            and self.file_error_count == 0
        )

    def to_dict(self):
        return {
            # Group A
            "total_records": self.total_records,
            "in_scope_records": self.in_scope_records,
            "excluded_records": self.excluded_records,
            "unresolved_records": self.unresolved_records,
            "file_error_count": self.file_error_count,

            # Group B
            "event_id_counts": dict(
                sorted(self.event_id_counts.items())
            ),
            "unique_event_ids": self.unique_event_ids,
            "records_with_event_id": (
                self.records_with_event_id
            ),
            "records_without_event_id": (
                self.records_without_event_id
            ),
            "valid_event_id_counts": dict(
                sorted(self.valid_event_id_counts.items())
            ),
            "invalid_event_id_counts": dict(
                sorted(self.invalid_event_id_counts.items())
            ),

            # Group C
            "target_run_id": self.target_run_id,
            "run_id_counts": dict(
                sorted(self.run_id_counts.items())
            ),
            "unique_run_ids": self.unique_run_ids,
            "records_without_run_id": (
                self.records_without_run_id
            ),
            "excluded_run_id_counts": dict(
                sorted(self.excluded_run_id_counts.items())
            ),

            # Group D
            "valid_records": self.valid_records,
            "invalid_records": self.invalid_records,
            "in_scope_invalid_records": (
                self.in_scope_invalid_records
            ),
            "unattributed_invalid_records": (
                self.unattributed_invalid_records
            ),
            "records_with_warnings": (
                self.records_with_warnings
            ),
            "error_rule_counts": dict(
                sorted(self.error_rule_counts.items())
            ),
            "warning_count": self.warning_count,
            "file_error_rule_counts": dict(
                sorted(self.file_error_rule_counts.items())
            ),

            # Group E
            "file_record_counts": dict(
                sorted(self.file_record_counts.items())
            ),
            "files_with_records": self.files_with_records,
            "file_error_counts": dict(
                sorted(self.file_error_counts.items())
            ),

            # Scan lifecycle
            "scan_finished": self.scan_finished,
            "scan_complete": self.scan_complete
        }

def update_run_statistics(
    statistics: MessageStatistics,
    result: RecordValidationResult
) -> None:

    if not isinstance(result, RecordValidationResult):
        raise TypeError(
            "Expected RecordValidationResult"
        )

    # Validate scope and classification.
    allowed_classifications = {
        SCOPE_IN: (CLASS_VALID, CLASS_INVALID),
        SCOPE_OTHER: (CLASS_EXCLUDED,),
        SCOPE_UNRESOLVED: (CLASS_INVALID,),
    }

    if result.scope not in allowed_classifications:
        raise ValueError(
            "Invalid record scope"
        )

    if result.classification not in (
        allowed_classifications[result.scope]
    ):
        raise ValueError(
            "Invalid scope and classification combination"
        )

    run_id = result.run_id

    # Excluded records must have a readable Run ID.
    if result.scope == SCOPE_OTHER:

        if not is_non_empty_string(run_id):
            raise ValueError(
                "Excluded record without readable Run ID"
            )

        if run_id == statistics.target_run_id:
            raise ValueError(
                "Target Run ID cannot be excluded"
            )

    # Count records without a readable Run ID.
    if not is_non_empty_string(run_id):

        statistics.records_without_run_id += 1

        return

    # Count every readable Run ID.
    statistics.run_id_counts[run_id] += 1

    # Count records consistently belonging to other runs.
    if result.scope == SCOPE_OTHER:

        statistics.excluded_run_id_counts[run_id] += 1


def update_event_statistics(
    statistics: MessageStatistics,
    result: RecordValidationResult
) -> None:

    if not isinstance(result, RecordValidationResult):
        raise TypeError(
            "Expected RecordValidationResult"
        )

    # Only count records belonging to the target scope.
    if result.scope != SCOPE_IN:
        return

    if result.classification not in (
        CLASS_VALID,
        CLASS_INVALID
    ):
        raise ValueError(
            "Invalid in-scope classification"
        )

    event_id = result.event_id

    # Count records without a readable Event ID.
    if not is_non_empty_string(event_id):
        statistics.records_without_event_id += 1
        return

    # Preserve every occurrence of the Event ID.
    statistics.event_id_counts[event_id] += 1

    if result.classification == CLASS_VALID:
        statistics.valid_event_id_counts[event_id] += 1

    else:
        statistics.invalid_event_id_counts[event_id] += 1


# ==========================================
# VALIDATION STATISTICS
# ==========================================

def update_validation_statistics(
    statistics: MessageStatistics,
    result: RecordValidationResult | FileValidationResult
) -> None:

    # Handle file-level validation errors
    if isinstance(result, FileValidationResult):

        if result.classification != "FILE_ERROR":
            raise ValueError(
                "Invalid file error classification"
            )

        rule_ids = [
            issue.rule_id
            for issue in result.errors
        ]

        statistics.file_error_count += 1

        statistics.file_error_rule_counts.update(
            rule_ids
        )

        if is_non_empty_string(result.source_file):

            statistics.file_error_counts[
                result.source_file
            ] += 1

        return

    # Reject unsupported result types
    if not isinstance(result, RecordValidationResult):

        raise TypeError(
            "Expected RecordValidationResult "
            "or FileValidationResult"
        )

    # Validate scope and classification
    allowed_classifications = {
        SCOPE_IN: (
            CLASS_VALID,
            CLASS_INVALID
        ),
        SCOPE_OTHER: (
            CLASS_EXCLUDED,
        ),
        SCOPE_UNRESOLVED: (
            CLASS_INVALID,
        )
    }

    if result.scope not in allowed_classifications:

        raise ValueError(
            "Invalid record scope"
        )

    if result.classification not in (
        allowed_classifications[result.scope]
    ):

        raise ValueError(
            "Invalid scope and classification combination"
        )

    # Validate diagnostic consistency
    if (
        result.classification == CLASS_VALID
        and result.errors
    ):

        raise ValueError(
            "Valid record cannot contain errors"
        )

    if (
        result.classification == CLASS_INVALID
        and not result.errors
    ):

        raise ValueError(
            "Invalid record must contain errors"
        )

    if (
        result.classification == CLASS_EXCLUDED
        and (result.errors or result.warnings)
    ):

        raise ValueError(
            "Excluded record cannot contain diagnostics"
        )

    rule_ids = [
        issue.rule_id
        for issue in result.errors
    ]

    # Count record scope and classification
    if result.scope == SCOPE_IN:

        statistics.in_scope_records += 1

        if result.classification == CLASS_VALID:

            statistics.valid_records += 1

        else:

            statistics.in_scope_invalid_records += 1

    elif result.scope == SCOPE_OTHER:

        statistics.excluded_records += 1

    elif result.scope == SCOPE_UNRESOLVED:

        statistics.unresolved_records += 1

        statistics.unattributed_invalid_records += 1

    # Count record-level validation errors
    statistics.error_rule_counts.update(
        rule_ids
    )

    # Count warnings
    if result.warnings:

        statistics.records_with_warnings += 1

        statistics.warning_count += len(
            result.warnings
        )

# ==========================================
# STATISTICS CONSISTENCY
# ==========================================

def validate_statistics_consistency(
    statistics: MessageStatistics
) -> None:

    s = statistics

    checks = {
        "Record classification": (
            s.total_records
            == s.valid_records
            + s.invalid_records
            + s.excluded_records
        ),

        "In-scope classification": (
            s.in_scope_records
            == s.valid_records
            + s.in_scope_invalid_records
        ),

        "Unresolved classification": (
            s.unresolved_records
            == s.unattributed_invalid_records
        ),

        "Event ID coverage": (
            s.in_scope_records
            == s.records_with_event_id
            + s.records_without_event_id
        ),

        "Event ID classification": (
            s.event_id_counts
            == s.valid_event_id_counts
            + s.invalid_event_id_counts
        ),

        "Run ID coverage": (
            s.total_records
            == sum(s.run_id_counts.values())
            + s.records_without_run_id
        ),

        "Excluded Run ID coverage": (
            s.excluded_records
            == sum(s.excluded_run_id_counts.values())
        ),

        "File record coverage": (
            s.total_records
            == sum(s.file_record_counts.values())
        ),

        "File error coverage": (
            sum(s.file_error_counts.values())
            <= s.file_error_count
        ),

        "Warning record coverage": (
            0 <= s.records_with_warnings
            <= s.in_scope_records
            + s.unresolved_records
        ),

        "Warning count": (
            s.warning_count
            >= s.records_with_warnings
        )
    }

    failed_checks = [
        name
        for name, passed in checks.items()
        if not passed
    ]

    if failed_checks:

        raise ValueError(
            "Inconsistent storage statistics: "
            + ", ".join(failed_checks)
        )

# ==========================================
# MULTI-FILE STORAGE STATISTICS
# ==========================================

def collect_storage_statistics(
    storage_dir: str | Path,
    target_run_id: str
) -> MessageStatistics:

    # Initialize independent statistics
    statistics = MessageStatistics(
        target_run_id
    )

    # Create streaming validation iterator
    results = iter_validation_results(
        storage_dir,
        target_run_id
    )

    try:

        for result in results:

            # Handle physical JSONL records
            if isinstance(
                result,
                RecordValidationResult
            ):

                if not is_non_empty_string(
                    result.source_file
                ):

                    raise ValueError(
                        "Record without source file"
                    )

                update_validation_statistics(
                    statistics,
                    result
                )

                update_event_statistics(
                    statistics,
                    result
                )

                update_run_statistics(
                    statistics,
                    result
                )

                statistics.file_record_counts[
                    result.source_file
                ] += 1

            # Handle file-level errors
            elif isinstance(
                result,
                FileValidationResult
            ):

                update_validation_statistics(
                    statistics,
                    result
                )

            else:

                raise TypeError(
                    "Unexpected validation result type"
                )

    finally:

        results.close()

    # Verify aggregated counters
    validate_statistics_consistency(
        statistics
    )

    # Mark the scan as finished
    statistics.scan_finished = True

    return statistics

def build_argument_parser():

    parser = argparse.ArgumentParser(
        description=(
            "EEWS JSONL storage message statistics"
        ),
        allow_abbrev=False
    )

    parser.add_argument(
        "--storage-dir",
        required=True,
        type=Path,
        help="Directory containing source JSONL files"
    )

    parser.add_argument(
        "--run-id",
        required=True,
        help="Target Run ID (8 uppercase hexadecimal characters)"
    )

    parser.add_argument(
        "--output-dir",
        required=True,
        type=Path,
        help="New directory for CSV and JSON reports"
    )

    return parser

def parse_cli_arguments(argv=None):

    parser = build_argument_parser()

    args = parser.parse_args(argv)

    if not is_strict_run_id(args.run_id):

        parser.error(
            "Invalid Run ID: expected 8 uppercase "
            "hexadecimal characters"
        )

    return args


def format_csv_value(value):

    if isinstance(value, bool):
        return "true" if value else "false"

    if value is None:
        return ""

    return value


def write_csv_report(output_file, header, rows):

    output_file = Path(output_file)

    with output_file.open(
        "x",
        encoding="utf-8",
        newline=""
    ) as file:

        writer = csv.writer(file)

        writer.writerow(header)

        for row in rows:

            writer.writerow(
                format_csv_value(value)
                for value in row
            )

    return output_file

def export_statistics_json(
    statistics,
    output_dir
):

    output_file = (
        Path(output_dir)
        / "message_statistics.json"
    )

    with output_file.open(
        "x",
        encoding="utf-8"
    ) as file:

        json.dump(
            statistics.to_dict(),
            file,
            ensure_ascii=False,
            indent=2,
            allow_nan=False
        )

        file.write("\n")

    return output_file

def export_summary_csv(
    statistics,
    output_dir
):

    output_file = (
        Path(output_dir)
        / "message_statistics.csv"
    )

    data = statistics.to_dict()

    rows = (
        (key, value)
        for key, value in data.items()
        if not isinstance(value, dict)
    )

    return write_csv_report(
        output_file,
        ("metric", "value"),
        rows
    )

def export_event_statistics_csv(
    statistics,
    output_dir
):

    output_file = (
        Path(output_dir)
        / "event_id_statistics.csv"
    )

    rows = (
        (
            event_id,
            statistics.event_id_counts[event_id],
            statistics.valid_event_id_counts.get(
                event_id, 0
            ),
            statistics.invalid_event_id_counts.get(
                event_id, 0
            )
        )
        for event_id in sorted(
            statistics.event_id_counts
        )
    )

    return write_csv_report(
        output_file,
        (
            "event_id",
            "total_count",
            "valid_count",
            "invalid_count"
        ),
        rows
    )

def export_run_statistics_csv(
    statistics,
    output_dir
):

    output_file = (
        Path(output_dir)
        / "run_id_statistics.csv"
    )

    rows = (
        (
            run_id,
            statistics.run_id_counts[run_id],
            statistics.excluded_run_id_counts.get(
                run_id, 0
            ),
            run_id == statistics.target_run_id
        )
        for run_id in sorted(
            statistics.run_id_counts
        )
    )

    return write_csv_report(
        output_file,
        (
            "run_id",
            "total_count",
            "excluded_count",
            "is_target"
        ),
        rows
    )

def export_file_statistics_csv(
    statistics,
    output_dir
):

    output_file = (
        Path(output_dir)
        / "file_statistics.csv"
    )

    source_files = sorted(
        set(statistics.file_record_counts)
        | set(statistics.file_error_counts)
    )

    rows = (
        (
            source_file,
            statistics.file_record_counts.get(
                source_file, 0
            ),
            statistics.file_error_counts.get(
                source_file, 0
            )
        )
        for source_file in source_files
    )

    return write_csv_report(
        output_file,
        (
            "source_file",
            "record_count",
            "file_error_count"
        ),
        rows
    )

def export_error_statistics_csv(
    statistics,
    output_dir
):

    output_file = (
        Path(output_dir)
        / "error_rule_statistics.csv"
    )

    def generate_rows():

        for rule_id, count in sorted(
            statistics.error_rule_counts.items()
        ):

            yield (
                "RECORD",
                rule_id,
                count
            )

        for rule_id, count in sorted(
            statistics.file_error_rule_counts.items()
        ):

            yield (
                "FILE",
                rule_id,
                count
            )

    return write_csv_report(
        output_file,
        (
            "error_scope",
            "rule_id",
            "occurrence_count"
        ),
        generate_rows()
    )

def validate_output_directory(
    storage_dir,
    output_dir
):

    storage_path = Path(
        storage_dir
    ).resolve()

    output_path = Path(
        output_dir
    ).resolve()

    project_root = (
        Path(__file__).resolve().parents[1]
    )

    protected_directories = (
        storage_path,
        project_root
        / "experiments"
        / "scaling_results"
        / "docker_storage",
        project_root
        / "experiments"
        / "offset_results"
        / "storage",
        project_root
        / "kafka"
        / "kafka-data"
    )

    for directory in protected_directories:

        protected_path = directory.resolve()

        if (
            output_path == protected_path
            or output_path.is_relative_to(
                protected_path
            )
        ):

            raise ValueError(
                "Output directory cannot be "
                "inside protected storage"
            )

    if (
        output_path.exists()
        or Path(output_dir).is_symlink()
    ):

        raise FileExistsError(
            "Output directory already exists: "
            + str(output_path)
        )

    return output_path

def export_all_statistics(
    statistics,
    storage_dir,
    output_dir
):

    if not statistics.scan_finished:

        raise ValueError(
            "Statistics scan has not finished"
        )

    validate_statistics_consistency(
        statistics
    )

    output_path = validate_output_directory(
        storage_dir,
        output_dir
    )

    exporters = (
        export_statistics_json,
        export_summary_csv,
        export_event_statistics_csv,
        export_run_statistics_csv,
        export_file_statistics_csv,
        export_error_statistics_csv
    )

    output_path.mkdir(
        parents=True,
        exist_ok=False
    )

    try:

        exported_files = []

        for exporter in exporters:

            exported_file = exporter(
                statistics,
                output_path
            )

            exported_files.append(
                exported_file
            )

        return tuple(exported_files)

    except Exception:

        shutil.rmtree(output_path)

        raise

def print_statistics_summary(statistics):

    print("=" * 65)

    print(
        "EEWS - STORAGE MESSAGE STATISTICS"
    )

    print("=" * 65)

    metrics = (
        ("Target Run ID",
         statistics.target_run_id),

        ("Total records",
         statistics.total_records),

        ("In-scope records",
         statistics.in_scope_records),

        ("Valid records",
         statistics.valid_records),

        ("Invalid records",
         statistics.invalid_records),

        ("Excluded records",
         statistics.excluded_records),

        ("Unresolved records",
         statistics.unresolved_records),

        ("Unique Event IDs",
         statistics.unique_event_ids),

        ("Records with Event ID",
         statistics.records_with_event_id),

        ("Records without Event ID",
         statistics.records_without_event_id),

        ("Unique Run IDs",
         statistics.unique_run_ids),

        ("Records without Run ID",
         statistics.records_without_run_id),

        ("Records with warnings",
         statistics.records_with_warnings),

        ("Warning count",
         statistics.warning_count),

        ("Files with records",
         statistics.files_with_records),

        ("File errors",
         statistics.file_error_count),

        ("Scan finished",
         statistics.scan_finished),

        ("Scan complete",
         statistics.scan_complete)
    )

    for label, value in metrics:

        print(f"{label:<28}: {value}")

    print("-" * 65)

    if statistics.scan_complete:

        print("Scan status: COMPLETE")

    else:

        print("Scan status: INCOMPLETE")

        print(
            "WARNING: Statistics may contain "
            "partial results"
        )

def print_exported_reports(exported_files):

    print("-" * 65)

    print("EXPORTED REPORTS")

    for file_path in exported_files:

        print(f"  {file_path.name}")

    print("-" * 65)

    print(
        "Total exported reports:",
        len(exported_files)
    )

    if exported_files:

        print(
            "Output directory:",
            exported_files[0].parent
        )

    print("Export status: SUCCESS")

def main(argv=None):

    args = parse_cli_arguments(argv)

    try:

        output_dir = validate_output_directory(
            args.storage_dir,
            args.output_dir
        )

        statistics = collect_storage_statistics(
            args.storage_dir,
            args.run_id
        )

        exported_files = export_all_statistics(
            statistics,
            args.storage_dir,
            output_dir
        )

        print_statistics_summary(
            statistics
        )

        print_exported_reports(
            exported_files
        )

        if not statistics.scan_complete:

            return 3

        return 0

    except Exception as error:

        print(
            "ERROR: "
            + type(error).__name__
            + ": "
            + str(error),
            file=sys.stderr
        )

        return 1


if __name__ == "__main__":

    sys.exit(main())