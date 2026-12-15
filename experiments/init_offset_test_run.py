import argparse
import copy
import csv
import json
import re
import shutil
import sys
import uuid

from datetime import datetime, timezone
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parent

RUNS_DIR = BASE_DIR / "offset_results" / "runs"
TEMPLATES_DIR = RUNS_DIR / "templates"

SCENARIO_PATTERN = re.compile(
    r"[A-Z][A-Z0-9]*(?:-[A-Z0-9]+)*"
)

RUN_ID_PATTERN = re.compile(r"[0-9A-F]{8}")

SOURCE_NAMES = (
    "seismic_raw",
    "p_wave_results",
    "storage_events",
    "archive_events",
    "alerts",
)

RUN_SUBDIRECTORIES = (
    "expected",
    "actual",
    "snapshots",
    "logs",
    "reports",
)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def read_json(path):
    with path.open("r", encoding="utf-8-sig") as file:
        data = json.load(file)

    if not isinstance(data, dict):
        raise ValueError(f"Expected JSON object: {path}")

    return data


def write_json(path, data):
    with path.open("x", encoding="utf-8") as file:
        json.dump(
            data,
            file,
            indent=4,
            ensure_ascii=False,
            allow_nan=False,
        )
        file.write("\n")


def read_csv_header(path, expected_columns):
    with path.open(
        "r",
        encoding="utf-8-sig",
        newline="",
    ) as file:
        rows = list(csv.reader(file))

    if len(rows) != 1:
        raise ValueError(
            f"CSV template must contain one header: {path}"
        )

    header = rows[0]

    if len(header) != expected_columns:
        raise ValueError(
            f"Invalid number of CSV columns: {path}"
        )

    if len(set(header)) != len(header):
        raise ValueError(
            f"Duplicate CSV columns: {path}"
        )

    if any(not field.strip() for field in header):
        raise ValueError(
            f"Empty CSV column name: {path}"
        )

    return header


def write_csv_header(path, header):
    with path.open(
        "x",
        encoding="utf-8",
        newline="",
    ) as file:
        writer = csv.writer(file)
        writer.writerow(header)


def validate_scenario_id(scenario_id):
    if not SCENARIO_PATTERN.fullmatch(scenario_id):
        raise ValueError(
            "Scenario ID must contain uppercase letters, "
            "digits, and single hyphen separators."
        )

    return scenario_id


def generate_test_id(scenario_id, runs_dir):
    validate_scenario_id(scenario_id)

    pattern = re.compile(
        rf"{re.escape(scenario_id)}-([0-9]{{3}})"
    )

    existing_numbers = []

    for path in runs_dir.iterdir():
        match = pattern.fullmatch(path.name.upper())

        if match:
            existing_numbers.append(int(match.group(1)))

    next_number = max(existing_numbers, default=0) + 1

    if next_number > 999:
        raise ValueError(
            f"Test ID limit reached for {scenario_id}"
        )

    return f"{scenario_id}-{next_number:03d}"


def collect_existing_run_ids(runs_dir):
    existing_ids = set()

    for path in runs_dir.iterdir():
        if not path.is_dir():
            continue

        if path.name == "templates":
            continue

        manifest_path = path / "manifest.json"

        if not manifest_path.is_file():
            continue

        manifest = read_json(manifest_path)

        identity = manifest.get("identity", {})
        run_id = identity.get("run_id")

        if not isinstance(run_id, str):
            raise ValueError(
                f"Missing Run ID: {manifest_path}"
            )

        if not RUN_ID_PATTERN.fullmatch(run_id):
            raise ValueError(
                f"Invalid Run ID: {manifest_path}"
            )

        if run_id in existing_ids:
            raise ValueError(
                f"Duplicate existing Run ID: {run_id}"
            )

        existing_ids.add(run_id)

    return existing_ids


def generate_run_id(existing_ids):
    for _ in range(1000):
        run_id = uuid.uuid4().hex[:8].upper()

        if run_id not in existing_ids:
            return run_id

    raise RuntimeError(
        "Unable to generate a unique Run ID"
    )


def load_templates(templates_dir):
    manifest = read_json(
        templates_dir / "manifest.template.json"
    )

    validation = read_json(
        templates_dir / "validation.template.json"
    )

    expected_header = read_csv_header(
        templates_dir / "expected_events.template.csv",
        expected_columns=16,
    )

    summary_header = read_csv_header(
        templates_dir / "validation_summary.template.csv",
        expected_columns=19,
    )

    if manifest.get("schema_version") != "1.0":
        raise ValueError("Unsupported manifest version")

    if validation.get("schema_version") != "1.0":
        raise ValueError("Unsupported validation version")

    if set(validation["sources"]) != set(SOURCE_NAMES):
        raise ValueError("Invalid validation sources")

    expected_summary_fields = (
        set(validation["identity"])
        | {"source"}
        | (
            set(validation["source_result_template"])
            - {"details"}
        )
    )

    if set(summary_header) != expected_summary_fields:
        raise ValueError(
            "CSV and JSON validation fields do not match"
        )

    for key, value in validation["criteria"].items():
        if manifest["validation"][key] != value:
            raise ValueError(
                f"Validation criterion mismatch: {key}"
            )

    expected_paths = {
        "expected_events_file": "expected/events.csv",
        "expected_payloads_file": "expected/events.jsonl",
    }

    for key, value in expected_paths.items():
        if manifest["expected_results"][key] != value:
            raise ValueError(
                f"Invalid expected evidence path: {key}"
            )

        if validation["evidence"][key] != value:
            raise ValueError(
                f"Invalid validation evidence path: {key}"
            )

    report_paths = {
        "summary_file": "reports/summary.csv",
        "validation_log": "reports/validation.log",
    }

    for key, value in report_paths.items():
        if manifest["evidence"][key] != value:
            raise ValueError(
                f"Invalid manifest report path: {key}"
            )

        if validation["evidence"][key] != value:
            raise ValueError(
                f"Invalid validation report path: {key}"
            )

    if (
        manifest["evidence"]["validation_file"]
        != "reports/validation.json"
    ):
        raise ValueError("Invalid validation JSON path")

    return (
        manifest,
        validation,
        expected_header,
        summary_header,
    )


def prepare_manifest(
    template,
    scenario_id,
    test_id,
    run_id,
    description,
):
    manifest = copy.deepcopy(template)

    manifest["identity"] = {
        "scenario_id": scenario_id,
        "test_id": test_id,
        "run_id": run_id,
    }

    manifest["description"] = description

    manifest["execution"].update({
        "status": "CREATED",
        "created_at": utc_now(),
        "started_at": None,
        "finished_at": None,
        "git_commit": None,
        "error": None,
    })

    manifest["validation"]["status"] = "NOT_RUN"

    return manifest


def prepare_validation(template, manifest):
    validation = copy.deepcopy(template)

    validation["identity"] = copy.deepcopy(
        manifest["identity"]
    )

    validation["validation"].update({
        "status": "NOT_RUN",
        "started_at": None,
        "finished_at": None,
        "validator_version": None,
        "error": None,
    })

    validation["criteria"] = {
        key: manifest["validation"][key]
        for key in validation["criteria"]
    }

    source_template = validation.pop(
        "source_result_template"
    )

    validation["sources"] = {
        source: copy.deepcopy(source_template)
        for source in SOURCE_NAMES
    }

    return validation


def initialize_run(
    scenario_id,
    description=None,
    runs_dir=RUNS_DIR,
    templates_dir=TEMPLATES_DIR,
):
    runs_dir = Path(runs_dir)
    templates_dir = Path(templates_dir)

    validate_scenario_id(scenario_id)

    if not runs_dir.is_dir():
        raise FileNotFoundError(
            f"Runs directory not found: {runs_dir}"
        )

    (
        manifest_template,
        validation_template,
        expected_header,
        summary_header,
    ) = load_templates(templates_dir)

    test_id = generate_test_id(
        scenario_id,
        runs_dir,
    )

    existing_ids = collect_existing_run_ids(
        runs_dir
    )

    run_id = generate_run_id(existing_ids)

    if description is None:
        description = f"Offset test scenario: {scenario_id}"

    manifest = prepare_manifest(
        manifest_template,
        scenario_id,
        test_id,
        run_id,
        description,
    )

    validation = prepare_validation(
        validation_template,
        manifest,
    )

    run_dir = runs_dir / test_id

    # Never overwrite an existing run directory.
    run_dir.mkdir(exist_ok=False)

    try:
        for name in RUN_SUBDIRECTORIES:
            (run_dir / name).mkdir()

        write_json(
            run_dir / "manifest.json",
            manifest,
        )

        write_csv_header(
            run_dir / "expected" / "events.csv",
            expected_header,
        )

        write_csv_header(
            run_dir / "reports" / "summary.csv",
            summary_header,
        )

        write_json(
            run_dir / "reports" / "validation.json",
            validation,
        )

    except Exception:
        # Remove only the directory created by this call.
        shutil.rmtree(run_dir)
        raise

    return run_dir, manifest


def main():
    parser = argparse.ArgumentParser(
        description=(
            "Initialize an isolated offset test run"
        )
    )

    parser.add_argument(
        "--scenario",
        required=True,
        help="Scenario ID, for example NORMAL",
    )

    parser.add_argument(
        "--description",
        default=None,
        help="Optional experiment description",
    )

    args = parser.parse_args()

    try:
        run_dir, manifest = initialize_run(
            scenario_id=args.scenario,
            description=args.description,
        )

    except (
        OSError,
        ValueError,
        RuntimeError,
        KeyError,
        TypeError,
    ) as error:
        print(
            f"Initialization failed: {error}",
            file=sys.stderr,
        )
        return 1

    identity = manifest["identity"]

    print("=" * 60)
    print("EEWS - OFFSET TEST RUN INITIALIZATION")
    print("=" * 60)

    print("Scenario ID:", identity["scenario_id"])
    print("Test ID:", identity["test_id"])
    print("Run ID:", identity["run_id"])
    print("Run directory:", run_dir)

    print(
        "Execution status:",
        manifest["execution"]["status"],
    )

    print(
        "Validation status:",
        manifest["validation"]["status"],
    )

    print("Created directories:", len(RUN_SUBDIRECTORIES))
    print("Created files: 4")
    print("Initialization: SUCCESS")

    return 0


if __name__ == "__main__":
    sys.exit(main())