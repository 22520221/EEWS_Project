import argparse
import json
import math
import os
import re
import sys

from dataclasses import dataclass, asdict
from datetime import datetime
from pathlib import Path
from typing import Iterator

# ==========================================
# STORAGE CONFIGURATION
# ==========================================

BASE_DIR = Path(__file__).resolve().parent

DEFAULT_STORAGE_DIR = (
    BASE_DIR / "offset_results" / "storage"
)

# ==========================================
# ARCHIVE SCHEMA CONFIGURATION
# ==========================================

BASE_FIELDS = (
    "schema_version",
    "event_type",
    "event_id",
    "run_id",
    "sequence",
    "station_id",
    "timestamp",
    "latitude",
    "longitude",
    "amplitude",
    "sampling_rate",
    "channel",
    "data_source",
    "archived_at"
)

WAVEFORM_FIELDS = (
    "waveform",
    "sample_count",
    "window_seconds",
    "signal_type"
)

CONFIRMATION_ONLY_FIELDS = (
    "waveform_stored",
    "storage_file",
    "storage_status",
    "storage_completed_at"
)

# ==========================================
# IDENTITY VALIDATION CONFIGURATION
# ==========================================

RUN_ID_PATTERN = re.compile(
    r"[0-9A-F]{8}"
)

EVENT_ID_PATTERN = re.compile(
    r"(.+)-([0-9]{6})"
)

MIN_SEQUENCE = 1
MAX_SEQUENCE = 999999

PROFILE_STRICT = "strict"
PROFILE_HISTORICAL = "historical"

SCOPE_IN = "IN_SCOPE"
SCOPE_OTHER = "OTHER_RUN"
SCOPE_UNRESOLVED = "UNRESOLVED"

# ==========================================
# SOURCE LINE MODEL
# ==========================================

@dataclass(frozen=True)
class SourceLine:
    """
    Represent one physical line from a JSONL file.
    """

    source_file: str
    line_number: int
    raw_bytes: bytes

# ==========================================
# VALIDATION RESULT MODELS
# ==========================================

@dataclass(frozen=True)
class ValidationIssue:

    rule_id: str
    message: str


@dataclass(frozen=True)
class ParsedRecord:

    source_file: str
    line_number: int
    record: dict | None
    errors: tuple[ValidationIssue, ...]

    @property
    def is_valid(self):

        return (
            self.record is not None
            and not self.errors
        )

# ==========================================
# IDENTITY VALIDATION RESULT
# ==========================================

@dataclass(frozen=True)
class IdentityResult:

    scope: str
    event_id: str | None
    run_id: str | None
    sequence: int | None
    errors: tuple[ValidationIssue, ...]

    @property
    def is_valid(self):

        return not self.errors

# ==========================================
# JSON VALIDATION EXCEPTION
# ==========================================

class JSONValidationError(ValueError):

    def __init__(self, rule_id, message):

        super().__init__(message)

        self.rule_id = rule_id

# ==========================================
# VALIDATE STORAGE DIRECTORY
# ==========================================

def validate_storage_directory(storage_dir):
    """
    Validate the input storage directory.

    This function does not create or modify
    the input directory.
    """

    path = Path(storage_dir)

    if not path.exists():
        raise FileNotFoundError(
            f"Storage directory does not exist: {path}"
        )

    if not path.is_dir():
        raise NotADirectoryError(
            f"Storage path is not a directory: {path}"
        )

    return path.resolve(strict=True)


# ==========================================
# DIRECTORY SCAN ERROR HANDLER
# ==========================================

def raise_scan_error(error):
    """
    Propagate directory access errors instead
    of silently skipping inaccessible paths.
    """

    raise error


# ==========================================
# DISCOVER JSONL FILES
# ==========================================

def discover_jsonl_files(storage_dir):
    """
    Discover JSONL files recursively.

    Symbolic links are excluded.

    Results are sorted by relative path
    to ensure deterministic ordering.
    """

    root = validate_storage_directory(
        storage_dir
    )

    files = []

    for current_dir, directories, filenames in os.walk(
        root,
        topdown=True,
        onerror=raise_scan_error,
        followlinks=False
    ):

        current_path = Path(current_dir)

        directories[:] = sorted(
            name
            for name in directories
            if not (current_path / name).is_symlink()
            and not (current_path / name).is_junction()
        )

        for filename in filenames:

            path = current_path / filename

            if path.suffix.lower() != ".jsonl":
                continue

            if path.is_symlink():
                continue

            if not path.is_file():
                continue

            files.append(path)

    return sorted(
        files,
        key=lambda path: (
            path.relative_to(root).as_posix()
        )
    )

# ==========================================
# READ SINGLE JSONL FILE
# ==========================================

def iter_jsonl_file(
    file_path,
    storage_root
) -> Iterator[SourceLine]:
    """
    Read one JSONL file line by line.

    Preserve original bytes and source location.
    """

    path = Path(file_path)
    root = Path(storage_root).resolve(strict=True)

    if path.is_symlink():
        raise ValueError(
            f"Symbolic links are not supported: {path}"
        )

    path = path.resolve(strict=True)

    if not path.is_file():
        raise ValueError(
            f"Not a regular file: {path}"
        )

    if path.suffix.lower() != ".jsonl":
        raise ValueError(
            f"Not a JSONL file: {path}"
        )

    try:

        relative_path = (
            path.relative_to(root).as_posix()
        )

    except ValueError as error:

        raise ValueError(
            f"File is outside storage directory: {path}"
        ) from error

    with path.open("rb") as stream:

        for line_number, raw_bytes in enumerate(
            stream,
            start=1
        ):

            yield SourceLine(
                source_file=relative_path,
                line_number=line_number,
                raw_bytes=raw_bytes
            )


# ==========================================
# READ MULTIPLE JSONL FILES
# ==========================================

def iter_storage_lines(
    storage_dir
) -> Iterator[SourceLine]:
    """
    Read all discovered JSONL files sequentially.
    """

    root = validate_storage_directory(
        storage_dir
    )

    files = discover_jsonl_files(root)

    for file_path in files:

        yield from iter_jsonl_file(
            file_path,
            root
        )


# ==========================================
# COUNT PHYSICAL LINES
# ==========================================

def count_storage_lines(storage_dir):
    """
    Count physical lines without loading
    all records into memory.
    """

    total_lines = 0
    total_bytes = 0

    for source_line in iter_storage_lines(
        storage_dir
    ):

        total_lines += 1

        total_bytes += len(
            source_line.raw_bytes
        )

    return {
        "total_lines": total_lines,
        "total_bytes": total_bytes
    }

# ==========================================
# STRICT JSON HELPERS
# ==========================================

def reject_non_finite_constant(value):

    raise JSONValidationError(
        "J05",
        f"Non-finite JSON constant: {value}"
    )


def parse_finite_float(value):

    number = float(value)

    if not math.isfinite(number):

        raise JSONValidationError(
            "J05",
            "Non-finite floating-point value"
        )

    return number


def reject_duplicate_keys(pairs):

    result = {}

    for key, value in pairs:

        if key in result:

            raise JSONValidationError(
                "J06",
                "Duplicate JSON object key"
            )

        result[key] = value

    return result

# ==========================================
# PARSE SINGLE JSONL LINE
# ==========================================

def parse_jsonl_line(source_line):

    def invalid(rule_id, message):

        return ParsedRecord(
            source_file=source_line.source_file,
            line_number=source_line.line_number,
            record=None,
            errors=(
                ValidationIssue(
                    rule_id,
                    message
                ),
            )
        )

    # J01 - UTF-8 encoding

    try:

        text = source_line.raw_bytes.decode(
            "utf-8",
            errors="strict"
        )

    except UnicodeDecodeError:

        return invalid(
            "J01",
            "Invalid UTF-8 encoding"
        )

    # J02 - Blank line

    if not text.strip():

        return invalid(
            "J02",
            "Blank JSONL line"
        )

    # J03, J05, J06 - JSON parsing

    try:

        record = json.loads(
            text,
            parse_constant=reject_non_finite_constant,
            parse_float=parse_finite_float,
            object_pairs_hook=reject_duplicate_keys
        )

    except JSONValidationError as error:

        return invalid(
            error.rule_id,
            str(error)
        )

    except json.JSONDecodeError as error:

        return invalid(
            "J03",
            f"Invalid JSON at column {error.colno}"
        )

    except (ValueError, RecursionError, OverflowError):

        return invalid(
            "J03",
            "JSON exceeds parser limits"
        )

    # J04 - JSON object

    if not isinstance(record, dict):

        return invalid(
            "J04",
            "JSON value must be an object"
        )

    return ParsedRecord(
        source_file=source_line.source_file,
        line_number=source_line.line_number,
        record=record,
        errors=()
    )

# ==========================================
# TIMESTAMP VALIDATION
# ==========================================

def is_timezone_aware_timestamp(value):

    if not isinstance(value, str):

        return False

    if not value.strip():

        return False

    try:

        parsed = datetime.fromisoformat(value)

        return (
            parsed.tzinfo is not None
            and parsed.utcoffset() is not None
        )

    except (ValueError, OverflowError):

        return False

# ==========================================
# ARCHIVE SCHEMA VALIDATION
# ==========================================

def validate_archive_schema(record):

    errors = []

    def add_error(rule_id, message):

        errors.append(
            ValidationIssue(
                rule_id,
                message
            )
        )

    # S01 - Schema version

    if (
        "schema_version" in record
        and record["schema_version"] != "1.0"
    ):

        add_error(
            "S01",
            "Unsupported schema version"
        )

    # S02 - Event type

    if (
        "event_type" in record
        and record["event_type"] != "archive.event"
    ):

        add_error(
            "S02",
            "Invalid archive event type"
        )

    # S03 - Base field presence

    missing_fields = [
        field
        for field in BASE_FIELDS
        if field not in record
    ]

    if missing_fields:

        add_error(
            "S03",
            "Missing base fields: "
            + ", ".join(missing_fields)
        )

    # S04 - Station ID

    if "station_id" in record:

        station_id = record["station_id"]

        if (
            not isinstance(station_id, str)
            or not station_id.strip()
        ):

            add_error(
                "S04",
                "Invalid station_id"
            )

    # S05 - Original event timestamp

    if "timestamp" in record:

        if not is_timezone_aware_timestamp(
            record["timestamp"]
        ):

            add_error(
                "S05",
                "Invalid event timestamp"
            )

    # S06 - Archive timestamp

    if "archived_at" in record:

        if not is_timezone_aware_timestamp(
            record["archived_at"]
        ):

            add_error(
                "S06",
                "Invalid archive timestamp"
            )

    # S07 - Waveform field consistency

    present_waveform_fields = [
        field
        for field in WAVEFORM_FIELDS
        if field in record
    ]

    if present_waveform_fields:

        missing_waveform_fields = [
            field
            for field in WAVEFORM_FIELDS
            if field not in record
        ]

        if missing_waveform_fields:

            add_error(
                "S07",
                "Missing waveform fields: "
                + ", ".join(
                    missing_waveform_fields
                )
            )

    # S08 - Confirmation-only fields

    confirmation_fields = [
        field
        for field in CONFIRMATION_ONLY_FIELDS
        if field in record
    ]

    if confirmation_fields:

        add_error(
            "S08",
            "Unexpected confirmation fields: "
            + ", ".join(confirmation_fields)
        )

    return tuple(errors)

# ==========================================
# PARSE AND VALIDATE RECORD
# ==========================================

def parse_and_validate_line(source_line):

    parsed = parse_jsonl_line(
        source_line
    )

    if parsed.record is None:

        return parsed

    schema_errors = validate_archive_schema(
        parsed.record
    )

    return ParsedRecord(
        source_file=parsed.source_file,
        line_number=parsed.line_number,
        record=parsed.record,
        errors=parsed.errors + schema_errors
    )


# ==========================================
# ITERATE PARSED STORAGE RECORDS
# ==========================================

def iter_parsed_records(
    storage_dir
) -> Iterator[ParsedRecord]:

    for source_line in iter_storage_lines(
        storage_dir
    ):

        yield parse_and_validate_line(
            source_line
        )

# ==========================================
# IDENTITY HELPERS
# ==========================================

def is_non_empty_string(value):

    return (
        isinstance(value, str)
        and bool(value.strip())
    )


def is_integer_sequence(value):

    return (
        isinstance(value, int)
        and not isinstance(value, bool)
    )


def is_valid_sequence(value):

    return (
        is_integer_sequence(value)
        and MIN_SEQUENCE <= value <= MAX_SEQUENCE
    )


def is_strict_run_id(value):

    return (
        isinstance(value, str)
        and RUN_ID_PATTERN.fullmatch(value)
        is not None
    )


def extract_event_identity(event_id):

    if not is_non_empty_string(event_id):

        return None, None

    match = EVENT_ID_PATTERN.fullmatch(
        event_id
    )

    if match is None:

        return None, None

    run_id = match.group(1)
    sequence = int(match.group(2))

    if not is_non_empty_string(run_id):

        return None, None

    if not is_valid_sequence(sequence):

        return None, None

    return run_id, sequence

# ==========================================
# VALIDATE RECORD IDENTITY
# ==========================================

def validate_record_identity(
    record,
    profile=PROFILE_STRICT
):

    if profile not in (
        PROFILE_STRICT,
        PROFILE_HISTORICAL
    ):

        raise ValueError(
            "Unsupported validation profile"
        )

    errors = []

    def add_error(rule_id, message):

        errors.append(
            ValidationIssue(
                rule_id,
                message
            )
        )

    event_id = record.get("event_id")
    run_id = record.get("run_id")
    sequence = record.get("sequence")

    # I01 - Event ID

    if not is_non_empty_string(event_id):

        add_error(
            "I01",
            "Invalid event_id"
        )

    # I02 - Run ID

    if (
        profile == PROFILE_STRICT
        or run_id is not None
    ):

        if not is_non_empty_string(run_id):

            add_error(
                "I02",
                "Invalid run_id"
            )

    # I03 and I04 - Sequence

    if (
        profile == PROFILE_STRICT
        or sequence is not None
    ):

        if not is_integer_sequence(sequence):

            add_error(
                "I03",
                "Sequence must be an integer"
            )

        elif not is_valid_sequence(sequence):

            add_error(
                "I04",
                "Sequence is outside valid range"
            )

    # I05 - Strict Run ID format

    if (
        profile == PROFILE_STRICT
        and is_non_empty_string(run_id)
        and not is_strict_run_id(run_id)
    ):

        add_error(
            "I05",
            "Invalid strict Run ID format"
        )

    # I06 - Event ID consistency

    if (
        is_non_empty_string(event_id)
        and is_non_empty_string(run_id)
        and is_valid_sequence(sequence)
    ):

        expected_event_id = (
            f"{run_id}-{sequence:06d}"
        )

        if event_id != expected_event_id:

            add_error(
                "I06",
                "Event ID does not match "
                "Run ID and Sequence"
            )

    return tuple(errors)

# ==========================================
# CLASSIFY RECORD SCOPE
# ==========================================

def classify_record_scope(
    record,
    target_run_id
):

    if not is_strict_run_id(target_run_id):

        raise ValueError(
            "Invalid target Run ID"
        )

    if record is None:

        return (
            SCOPE_UNRESOLVED,
            (
                ValidationIssue(
                    "I08",
                    "Record identity is unreadable"
                ),
            )
        )

    declared_run = record.get("run_id")

    event_run, event_sequence = (
        extract_event_identity(
            record.get("event_id")
        )
    )

    declared_sequence = record.get(
        "sequence"
    )

    declared_run_valid = (
        is_non_empty_string(declared_run)
    )

    # A record related to the target run
    # must never be silently excluded.

    raw_event_id = record.get("event_id")

    has_target_prefix = (
        isinstance(raw_event_id, str)
        and raw_event_id.startswith(
            target_run_id + "-"
        )
    )

    if (
        declared_run == target_run_id
        or event_run == target_run_id
        or has_target_prefix
    ):

        consistent = (
            declared_run == target_run_id
            and event_run == target_run_id
            and is_valid_sequence(
                declared_sequence
            )
            and declared_sequence
            == event_sequence
        )

        if consistent:

            return SCOPE_IN, ()

        return (
            SCOPE_IN,
            (
                ValidationIssue(
                    "I08",
                    "Conflicting or incomplete "
                    "target run identity"
                ),
            )
        )

    # Exclude another run only when
    # its identity is internally consistent.

    if (
        declared_run_valid
        and event_run is not None
        and declared_run == event_run
        and is_valid_sequence(
            declared_sequence
        )
        and declared_sequence
        == event_sequence
    ):

        return SCOPE_OTHER, ()

    # Identity cannot be resolved safely.

    return (
        SCOPE_UNRESOLVED,
        (
            ValidationIssue(
                "I08",
                "Unresolved or conflicting "
                "record identity"
            ),
        )
    )

# ==========================================
# INSPECT RECORD IDENTITY
# ==========================================

def inspect_record_identity(
    record,
    target_run_id
):

    scope, scope_errors = (
        classify_record_scope(
            record,
            target_run_id
        )
    )

    if record is None:

        return IdentityResult(
            scope=scope,
            event_id=None,
            run_id=None,
            sequence=None,
            errors=scope_errors
        )

    event_id = record.get("event_id")
    run_id = record.get("run_id")
    sequence = record.get("sequence")

    identity_errors = ()

    if scope == SCOPE_IN:

        identity_errors = (
            validate_record_identity(
                record,
                profile=PROFILE_STRICT
            )
        )

    return IdentityResult(
        scope=scope,

        event_id=(
            event_id
            if is_non_empty_string(event_id)
            else None
        ),

        run_id=(
            run_id
            if is_non_empty_string(run_id)
            else None
        ),

        sequence=(
            sequence
            if is_integer_sequence(sequence)
            else None
        ),

        errors=identity_errors + scope_errors
    )

# ==========================================
# PRINT DISCOVERY RESULTS
# ==========================================

def print_discovery_results(storage_dir, files):

    root = validate_storage_directory(
        storage_dir
    )

    print("=" * 60)
    print("EEWS - JSONL STORAGE FILE DISCOVERY")
    print("=" * 60)

    print(f"Storage directory: {root}")
    print(f"JSONL files: {len(files)}")

    total_bytes = 0

    for index, path in enumerate(
        files,
        start=1
    ):

        relative_path = (
            path.relative_to(root).as_posix()
        )

        size_bytes = path.stat().st_size

        total_bytes += size_bytes

        print(
            f"{index}. {relative_path} "
            f"- {size_bytes} bytes"
        )

    print("-" * 60)
    print(f"Total bytes: {total_bytes}")

    if not files:
        print("No JSONL files found")

    print("File discovery: SUCCESS")


# ==========================================
# COMMAND LINE INTERFACE
# ==========================================

# ==========================================
# NUMERIC VALIDATION
# ==========================================

DEFAULT_SIGNAL_TYPES = frozenset({
    "noise",
    "p_wave"
})

NUMERIC_FIELDS = (
    "amplitude",
    "sampling_rate",
    "latitude",
    "longitude",
    "sample_count",
    "window_seconds"
)


def is_finite_number(value):

    if isinstance(value, bool):
        return False

    if not isinstance(value, (int, float)):
        return False

    try:
        return math.isfinite(value)

    except (OverflowError, TypeError, ValueError):
        return False


def validate_numeric_fields(
    record,
    profile="strict"
):

    if profile not in ("strict", "historical"):
        raise ValueError(
            f"Unknown validation profile: {profile}"
        )

    errors = []

    amplitude = record.get("amplitude")

    if (
        not is_finite_number(amplitude)
        or amplitude < 0
    ):
        errors.append(
            ValidationIssue(
                "N01",
                "Amplitude must be finite and non-negative"
            )
        )

    sampling_rate = record.get("sampling_rate")

    has_waveform = any(
        field in record
        for field in WAVEFORM_FIELDS
    )

    requires_sampling_rate = (
        has_waveform
        or sampling_rate is not None
    )

    if requires_sampling_rate:

        if (
            not is_finite_number(sampling_rate)
            or sampling_rate <= 0
        ):
            errors.append(
                ValidationIssue(
                    "N02",
                    "Sampling rate must be finite and positive"
                )
            )

    latitude = record.get("latitude")

    if latitude is not None:

        if (
            not is_finite_number(latitude)
            or not -90 <= latitude <= 90
        ):
            errors.append(
                ValidationIssue(
                    "N03",
                    "Latitude must be between -90 and 90"
                )
            )

    longitude = record.get("longitude")

    if longitude is not None:

        if (
            not is_finite_number(longitude)
            or not -180 <= longitude <= 180
        ):
            errors.append(
                ValidationIssue(
                    "N04",
                    "Longitude must be between -180 and 180"
                )
            )

    boolean_fields = [
        field
        for field in NUMERIC_FIELDS
        if isinstance(record.get(field), bool)
    ]

    if boolean_fields:

        errors.append(
            ValidationIssue(
                "N05",
                "Boolean numeric fields: "
                + ", ".join(boolean_fields)
            )
        )

    return tuple(errors)

# ==========================================
# WAVEFORM VALIDATION
# ==========================================

def validate_waveform_fields(
    record,
    allowed_signal_types=DEFAULT_SIGNAL_TYPES
):

    errors = []

    has_waveform_metadata = any(
        field in record
        for field in WAVEFORM_FIELDS
    )

    # Amplitude-only record
    if not has_waveform_metadata:
        return tuple(errors)

    waveform = record.get("waveform")

    waveform_valid = (
        isinstance(waveform, list)
        and len(waveform) > 0
    )

    # W01: Waveform structure
    if not waveform_valid:

        errors.append(
            ValidationIssue(
                "W01",
                "Waveform must be a non-empty array"
            )
        )

    # W02: Waveform sample values
    if waveform_valid:

        invalid_count = 0
        first_invalid_index = None

        for index, sample in enumerate(waveform):

            if not is_finite_number(sample):

                invalid_count += 1

                if first_invalid_index is None:
                    first_invalid_index = index

        if invalid_count:

            errors.append(
                ValidationIssue(
                    "W02",
                    f"Invalid waveform samples: "
                    f"{invalid_count}; "
                    f"first invalid index: "
                    f"{first_invalid_index}"
                )
            )

    # W03: Sample count type and range
    sample_count = record.get("sample_count")

    sample_count_valid = (
        isinstance(sample_count, int)
        and not isinstance(sample_count, bool)
        and sample_count > 0
    )

    if not sample_count_valid:

        errors.append(
            ValidationIssue(
                "W03",
                "Sample count must be a positive integer"
            )
        )

    # W04: Sample count consistency
    if waveform_valid and sample_count_valid:

        if sample_count != len(waveform):

            errors.append(
                ValidationIssue(
                    "W04",
                    f"Sample count mismatch: "
                    f"declared={sample_count}, "
                    f"actual={len(waveform)}"
                )
            )

    # W05: Window duration
    window_seconds = record.get("window_seconds")

    window_valid = (
        is_finite_number(window_seconds)
        and window_seconds > 0
    )

    if not window_valid:

        errors.append(
            ValidationIssue(
                "W05",
                "Window seconds must be finite and positive"
            )
        )

    # W06: Window duration consistency
    sampling_rate = record.get("sampling_rate")

    sampling_rate_valid = (
        is_finite_number(sampling_rate)
        and sampling_rate > 0
    )

    if (
        sample_count_valid
        and window_valid
        and sampling_rate_valid
    ):

        try:

            expected_duration = (
                sample_count / sampling_rate
            )

            duration_matches = (
                math.isfinite(expected_duration)
                and math.isclose(
                    window_seconds,
                    expected_duration,
                    rel_tol=1e-9,
                    abs_tol=1e-9
                )
            )

        except (OverflowError, ValueError):
            duration_matches = False

        if not duration_matches:

            errors.append(
                ValidationIssue(
                    "W06",
                    "Window seconds does not match "
                    "sample_count / sampling_rate"
                )
            )

    # W07: Signal type
    signal_type = record.get("signal_type")

    if (
        not isinstance(signal_type, str)
        or signal_type not in allowed_signal_types
    ):

        errors.append(
            ValidationIssue(
                "W07",
                "Signal type is not supported "
                "by the experiment configuration"
            )
        )

    return tuple(errors)

# ==========================================
# COMBINED SIGNAL CONTENT VALIDATION
# ==========================================

def validate_signal_content(
    record,
    profile="strict",
    allowed_signal_types=DEFAULT_SIGNAL_TYPES
):

    if not isinstance(record, dict):

        raise TypeError(
            "Signal record must be a dictionary"
        )

    numeric_errors = validate_numeric_fields(
        record,
        profile=profile
    )

    waveform_errors = validate_waveform_fields(
        record,
        allowed_signal_types=allowed_signal_types
    )

    return numeric_errors + waveform_errors

# ==========================================
# VALIDATION RESULT MODELS
# ==========================================

CLASS_VALID = "VALID"
CLASS_INVALID = "INVALID"
CLASS_EXCLUDED = "EXCLUDED"


@dataclass(frozen=True)
class RecordValidationResult:

    source_file: str
    line_number: int

    event_id: str | None
    run_id: str | None
    sequence: int | None

    scope: str
    classification: str

    errors: tuple[ValidationIssue, ...] = ()
    warnings: tuple[str, ...] = ()

    @property
    def is_valid(self):

        return self.classification == CLASS_VALID

    @property
    def is_invalid(self):

        return self.classification == CLASS_INVALID

    @property
    def is_excluded(self):

        return self.classification == CLASS_EXCLUDED

    @property
    def is_unattributed_invalid(self):

        return (
            self.is_invalid
            and self.scope == SCOPE_UNRESOLVED
        )

    def to_dict(self):

        result = asdict(self)

        result["errors"] = [
            asdict(error)
            for error in self.errors
        ]

        result["warnings"] = list(
            self.warnings
        )

        return result


@dataclass(frozen=True)
class FileValidationResult:

    source_file: str | None
    errors: tuple[ValidationIssue, ...]

    classification: str = "FILE_ERROR"

    def to_dict(self):

        return {
            "source_file": self.source_file,
            "classification": self.classification,
            "errors": [
                asdict(error)
                for error in self.errors
            ]
        }

# ==========================================
# VALIDATION WARNINGS
# ==========================================

def collect_record_warnings(record):

    known_fields = (
        set(BASE_FIELDS)
        | set(WAVEFORM_FIELDS)
        | set(CONFIRMATION_ONLY_FIELDS)
    )

    unknown_fields = sorted(
        set(record) - known_fields
    )

    warnings = []

    if unknown_fields:

        warnings.append(
            "Unknown fields: "
            + ", ".join(unknown_fields)
        )

    return tuple(warnings)

# ==========================================
# RECORD VALIDATION
# ==========================================

def validate_source_line(
    source_line,
    target_run_id,
    allowed_signal_types=DEFAULT_SIGNAL_TYPES
):

    if not is_strict_run_id(target_run_id):

        raise ValueError(
            "Invalid target Run ID"
        )

    parsed = parse_jsonl_line(source_line)

    identity = inspect_record_identity(
        parsed.record,
        target_run_id
    )

    errors = ()
    warnings = ()

    # JSON parsing failed.
    if parsed.record is None:

        classification = CLASS_INVALID

        errors = (
            parsed.errors
            + identity.errors
        )

    # Consistently attributable to another run.
    elif identity.scope == SCOPE_OTHER:

        classification = CLASS_EXCLUDED

    # Identity cannot be safely resolved.
    elif identity.scope == SCOPE_UNRESOLVED:

        classification = CLASS_INVALID

        errors = identity.errors

    # Record belongs to the target run.
    else:

        schema_errors = validate_archive_schema(
            parsed.record
        )

        signal_errors = validate_signal_content(
            parsed.record,
            profile=PROFILE_STRICT,
            allowed_signal_types=allowed_signal_types
        )

        errors = (
            schema_errors
            + identity.errors
            + signal_errors
        )

        warnings = collect_record_warnings(
            parsed.record
        )

        classification = (
            CLASS_INVALID
            if errors
            else CLASS_VALID
        )

    return RecordValidationResult(
        source_file=parsed.source_file,
        line_number=parsed.line_number,

        event_id=identity.event_id,
        run_id=identity.run_id,
        sequence=identity.sequence,

        scope=identity.scope,
        classification=classification,

        errors=errors,
        warnings=warnings
    )

# ==========================================
# STORAGE VALIDATION STREAM
# ==========================================

def iter_validation_results(
    storage_dir,
    target_run_id,
    allowed_signal_types=DEFAULT_SIGNAL_TYPES
) -> Iterator[
    RecordValidationResult | FileValidationResult
]:

    if not is_strict_run_id(target_run_id):

        raise ValueError(
            "Invalid target Run ID"
        )

    # Validate the storage directory.
    try:

        root = validate_storage_directory(
            storage_dir
        )

    except (OSError, ValueError) as error:

        yield FileValidationResult(
            source_file=None,
            errors=(
                ValidationIssue(
                    "F01",
                    "Invalid storage directory: "
                    + type(error).__name__
                ),
            )
        )

        return

    # Discover JSONL files.
    try:

        files = discover_jsonl_files(root)

    except (OSError, ValueError) as error:

        yield FileValidationResult(
            source_file=None,
            errors=(
                ValidationIssue(
                    "F03",
                    "Storage discovery failed: "
                    + type(error).__name__
                ),
            )
        )

        return

    # Process each file independently.
    for file_path in files:

        relative_path = (
            file_path.relative_to(root).as_posix()
        )

        reader = iter_jsonl_file(
            file_path,
            root
        )

        try:

            while True:

                try:

                    source_line = next(reader)

                except StopIteration:

                    break

                except (OSError, ValueError) as error:

                    yield FileValidationResult(
                        source_file=relative_path,
                        errors=(
                            ValidationIssue(
                                "F03",
                                "JSONL reading failed: "
                                + type(error).__name__
                            ),
                        )
                    )

                    break

                yield validate_source_line(
                    source_line,
                    target_run_id,
                    allowed_signal_types=(
                        allowed_signal_types
                    )
                )

        finally:

            reader.close()

def main():

    parser = argparse.ArgumentParser(
        description=(
            "Discover archived seismic JSONL files"
        )
    )

    parser.add_argument(
        "--storage-dir",
        type=Path,
        default=DEFAULT_STORAGE_DIR,
        help="Input storage directory"
    )

    args = parser.parse_args()

    try:

        files = discover_jsonl_files(
            args.storage_dir
        )

        print_discovery_results(
            args.storage_dir,
            files
        )

        return 0

    except (OSError, ValueError) as error:

        print(
            f"File discovery failed: {error}",
            file=sys.stderr
        )

        return 1


if __name__ == "__main__":
    sys.exit(main())