# Offset and Storage Experiment Runs

## Purpose

This directory organizes evidence for individual offset, storage validation, and failure recovery experiments.

Each experiment has a separate directory identified by its test ID.

## Directory Structure

```text
runs/
    README.md
    TEST-ID/
        manifest.json
        expected/
        actual/
        snapshots/
        logs/
        reports/
```

## Directory Responsibilities

| Component | Responsibility |
|---|---|
| manifest.json | Experiment identity, configuration, and execution metadata |
| expected/ | Expected event identities and reference payloads |
| actual/ | Collected Kafka messages and archived records |
| snapshots/ | Kafka offsets, consumer groups, and container states |
| logs/ | Experiment execution logs |
| reports/ | Validation results and experiment summaries |

## Storage Isolation

The Archiver continues to write to:

`experiments/offset_results/storage/`

The existing Docker bind mount remains unchanged.

Experiment directories contain collected evidence and do not replace the live Archiver storage directory.

## Data Management Rules

- Preserve existing storage files between experiments.
- Identify events using unique run IDs and event IDs.
- Record Kafka offset ranges separately for each partition.
- Use inclusive start offsets and exclusive end offsets.
- Do not reset consumer offsets unless explicitly required by a controlled test scenario.
- Do not overwrite evidence from a previous experiment.
- Report malformed JSONL records separately when their run IDs cannot be determined.
- Keep raw seismic payloads and generated JSONL files outside version control.
- Commit only reviewed source code, configuration, metadata, and appropriately sized evidence files.
- Preserve the original baseline and scaling experiment results.

## Validation Scope

Future validation tools will identify:

- Missing events.
- Duplicate event IDs and excess duplicate records.
- Unexpected events.
- Invalid or malformed records.
- Payload mismatches.
- Message completeness rates.

The directory structure supports controlled experiments but does not itself establish failure recovery, exactly-once processing, or storage durability guarantees.

## Automated Run Initialization

The experiment directory structure can be initialized automatically
using the following Python utility:

`experiments/init_offset_test_run.py`

The utility uses Python standard libraries and does not require
additional dependencies.

### Usage

Run the following command from the project root:

```cmd
python experiments\init_offset_test_run.py --scenario NORMAL
```

An optional experiment description can be provided:

```cmd
python experiments\init_offset_test_run.py --scenario NORMAL --description "Normal operation test"
```

These commands create a new experiment directory.
They do not execute the Kafka pipeline.

### Initialization Behavior

The initializer performs the following operations:

- Validates the Scenario ID.
- Generates the next sequential Test ID.
- Generates an eight-character hexadecimal Run ID.
- Checks existing manifests for duplicate Run IDs.
- Loads and checks the four experiment templates.
- Creates five evidence subdirectories.
- Initializes the manifest and three evidence files.
- Prevents overwriting existing experiment directories.
- Removes incomplete directories after handled initialization errors.

### Generated Directory Structure

```text
TEST-ID/
|   manifest.json
|
+---expected/
|       events.csv
|
+---actual/
+---snapshots/
+---logs/
---reports/
        summary.csv
        validation.json
```

The initial execution status is CREATED.

The initial validation status is NOT_RUN.

The expected events CSV and validation summary CSV contain headers
only. Unmeasured validation values remain null.

The initializer does not generate expected payloads, send Kafka
messages, collect actual records, or execute validation.

### Experiment Specifications

The experiment structure is documented in the following files:

| Document | Purpose |
|---|---|
| IDENTIFIERS.md | Scenario, Test, Run and Event ID conventions |
| MANIFEST.md | Experiment configuration and execution metadata |
| EXPECTED_EVENTS.md | Expected events and payload integrity rules |
| VALIDATION_REPORT.md | Validation metrics and evaluation criteria |

### Initialization Verification

The initializer was verified using Python 3.13.7.

The unit test suite is located at:

`tests/test_init_offset_test_run.py`

Run the unit tests from the project root:

```cmd
python -m unittest discover -s tests -p "test_init_offset_test_run.py" -v
```

The recorded verification completed 16 out of 16 unit tests
successfully in 0.789 seconds.

Two integration test directories were created:

| Scenario ID | Test ID | Run ID |
|---|---|---|
| INIT-CHECK | INIT-CHECK-001 | 8AEC2EBB |
| INIT-CHECK | INIT-CHECK-002 | D70F70BD |

Both directories contain five evidence subdirectories and four
initialized files.

The integration checks confirmed consistent identities,
manifest configuration, validation criteria, CSV headers,
and version control exclusion rules.

SHA-256 snapshot comparisons confirmed that:

- All eight existing main storage files remained unchanged.
- The isolated test storage remained empty.
- All four files in INIT-CHECK-001 remained unchanged after
  INIT-CHECK-002 was initialized.

### Verification Evidence

The following evidence is stored under experiments/offset_results:

| Evidence | Relative path |
|---|---|
| Unit test log | logs/run_initialization_unit_tests.log |
| Verification summary | run_initialization_summary.csv |
| Main storage before | snapshots/before_run_initialization_main_sha256.log |
| Main storage after | snapshots/after_run_initialization_main_sha256.log |
| Test storage before | snapshots/before_run_initialization_test_sha256.log |
| Test storage after | snapshots/after_run_initialization_test_sha256.log |
| First run before | snapshots/before_second_run_sha256.log |
| First run after | snapshots/after_second_run_sha256.log |

The verification summary can be regenerated using:

```cmd
python experiments\summarize_run_initialization.py
```

The recorded summary passed all ten evidence checks.

### Version Control Considerations

Git does not preserve empty directories.

The actual, snapshots and logs directories may therefore be absent
from a fresh clone of an initialized experiment.

The initializer creates the complete directory structure for new
experiments.

Raw JSONL payloads and actual evidence directories are excluded
from version control.

Existing experiment identities and evidence must not be overwritten
or reused for unrelated experiments.

### Initialization Limitations

The initializer is intended for sequential execution.

Concurrent initialization is not supported.

Run ID collision checks are limited to registered experiment
manifests.

The initializer performs selected template consistency checks,
not complete schema validation.

Scenario names do not automatically activate failure injection.

The INIT-CHECK experiments verify directory initialization only.
Their execution and validation statuses remain CREATED and NOT_RUN.

Snapshot comparisons establish file consistency at the recorded
observation points. They do not establish storage durability,
exactly-once processing, or recovery guarantees.

## JSONL Storage Validation

### Validation Specification

The JSONL storage validation rules are documented
in `JSONL_VALIDATION.md`.

The specification defines 38 rules covering file
handling, JSON parsing, archive schema, record
identity, numeric values, and waveform consistency.

### Validation Utilities

| Utility | Responsibility |
| --- | --- |
| validate_offset_storage.py | JSONL discovery, reading, and record validation |
| summarize_jsonl_validation.py | Verification evidence summary |

Both utilities are located in the experiments
directory.

### Validation Evidence

The following evidence is stored in the parent
offset_results directory:

- logs/jsonl_validation_unit_tests.log
- logs/jsonl_summary_unit_tests.log
- jsonl_validation_summary.csv
- snapshots/after_jsonl_unit_tests_main_sha256.log

### Verification Results

- 120 storage validation unit tests passed.
- 20 evidence summary unit tests passed.
- 16 run initialization regression tests passed.
- All 12 evidence summary criteria passed.
- All 7 JSONL verification snapshots matched the baseline.
- All 8 protected main storage files remained unchanged.
- The isolated test storage remained empty.

### Validation Scope

Record-level validation is independent of Kafka
consumer offsets and processing services.

Expected event comparison, completeness metrics,
duplicate detection, and payload integrity checks
will be implemented in subsequent tasks.

## Storage Message Statistics

Implementation: experiments/offset_storage_statistics.py

The statistics tool reads JSONL storage files and aggregates:

- Total, valid, invalid and excluded records.
- Event ID occurrence counts.
- Run ID occurrence counts.
- Record and file validation errors.
- Per-file statistics.

The tool exports six JSON and CSV reports without modifying
source storage files or overwriting existing reports.

CLI example:

python -m experiments.offset_storage_statistics --storage-dir experiments/offset_results/storage --run-id A7F29C10 --output-dir experiments/offset_results/statistics/A7F29C10

Exit codes:

- 0: Scan completed and reports exported.
- 1: Execution or export failure.
- 2: Invalid command-line arguments.
- 3: Incomplete scan with reports exported.

Verification results:

- Statistics unit tests: 146/146 PASS.
- CLI unit tests: 60/60 PASS.
- Full regression: 348/348 PASS.
- CLI integration: 22/22 PASS.
- Storage preservation: 12/12 PASS.

Evidence files are available in offset_results/logs.

The main storage remains unchanged, including five JSONL
files containing 277 records.

Limitations:

Observed statistics do not independently prove message
completeness, payload integrity or exactly-once processing.
These properties require expected-event comparison and
failure-recovery experiments.

## Expected Event Validation

Implementation: experiments/validate_expected_events.py

The validator compares independently defined expected
event IDs with actual JSONL storage records.

Supported metrics:

- Missing, duplicate and unexpected event IDs.
- Invalid records and excluded records.
- Identifier-based completeness and message loss.
- Schema-valid completeness.

Verification results:

- Expected event unit tests: 11/11 PASS.
- Full project regression: 359/359 PASS.
- Combined validation scenario: PASS.
- Storage preservation: 12/12 PASS.

The combined scenario contains five expected events
and seven physical records, including one unrelated
run record.

Results:

- Completeness: 80%.
- Message loss: 20%.
- Schema-valid completeness: 60%.
- Missing event IDs: 1.
- Duplicate records: 1.
- Unexpected event IDs: 1.
- Invalid records: 1.

The expected validation status is FAIL because the
fixture intentionally contains anomalous records.

Evidence: ../expected_event_validation_sample.json

Payload hash comparison and runtime Kafka recovery
validation are not covered by this verification.

## Storage Test Environment Summary

The isolated storage test environment is ready for
controlled offset and failure-recovery experiments.

The main storage remains unchanged:

- Protected files: 8.
- JSONL files: 5.
- Historical records: 277.
- Historical JSONL bytes: 2996883.

The isolated Kafka test storage remains empty.

## Fault Injection

Fault injection is implemented in the Archiver
consumer for controlled offset recovery experiments.

Supported modes:

- none: normal processing.
- before_commit: terminate after storage and Kafka
  confirmation, but before committing the offset.
- after_commit: terminate after committing the offset.

Configuration:

- ENABLE_OFFSET_TEST_FAULTS
- FAULT_MODE
- FAULT_RUN_ID
- FAULT_SEQUENCE

Fault injection is disabled by default and restricted
by configuration to the isolated offset test pipeline.

The selected process terminates with exit code 99.

Verification results:

- Existing Archiver unit tests: 12/12 PASS.
- Fault disabled: PASS, exit code 0.
- Before commit: PASS, exit code 99.
- After commit: PASS, exit code 99.
- Non-target events and stages: PASS, exit code 0.

The offset-test Archiver Docker image was built
successfully.

These tests verify fault activation and process
termination only. Actual Kafka offset recovery,
message loss and duplication will be evaluated
in subsequent pipeline experiments.
