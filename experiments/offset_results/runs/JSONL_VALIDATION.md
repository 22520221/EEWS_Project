# JSONL Storage Validation Specification

## Purpose

The JSONL validation utility reads archived seismic events

from multiple Archiver worker files.

It provides record-level validation and source information

for subsequent completeness and payload integrity analysis.

The utility must not modify source storage files or Kafka offsets.

## Existing Storage Format

The Archiver stores events in UTF-8 JSONL files.

Each physical line represents one serialized event.

The filename convention is:

YYYY-MM-DD_WORKER_ID.jsonl

The filename date uses UTC.

The storage writer opens files in append mode.

The existing main storage inspection identified:

* 5 JSONL files.
* 277 physical lines.
* 2996883 bytes.
* 4 files containing sampled archive events.
* 1 bind mount test file containing a diagnostic record.

The isolated test storage contained no files.

These observations do not establish that all existing

archive records are valid or complete.

## Supported Record Types

The archive event schema supports two data modes:

* Amplitude mode with 14 base fields.
* Waveform mode with 14 base fields and 4 additional fields.

Archive confirmations are not storage records.

Historical records may contain legacy identifiers or

nullable metadata.

## Base Fields

The base archive event fields are:

* schema_version
* event_type
* event_id
* run_id
* sequence
* station_id
* timestamp
* latitude
* longitude
* amplitude
* sampling_rate
* channel
* data_source
* archived_at

## Waveform Fields

Waveform records contain four additional fields:

* waveform
* sample_count
* window_seconds
* signal_type

## File Validation

| Rule | Requirement |

|---|---|

| F01 | The input directory must exist. |

| F02 | Only JSONL files are selected. |

| F03 | Selected files must be readable. |

| F04 | Source files must not be modified. |

File discovery must produce deterministic ordering.

Empty files contain zero records and must not be

interpreted as proof of successful archiving.

File access failures must be reported.

## JSON Validation

| Rule | Requirement |

|---|---|

| J01 | Each line must contain valid UTF-8 data. |

| J02 | Blank lines are invalid records. |

| J03 | Each line must contain valid JSON. |

| J04 | Each JSON value must be an object. |

| J05 | Non-finite numeric values are rejected. |

| J06 | Duplicate JSON object keys are rejected. |

Malformed lines must not be silently discarded.

A final valid JSON object without a newline is accepted.

## Schema Validation

| Rule | Requirement |

|---|---|

| S01 | schema_version must equal 1.0 as a string. |

| S02 | event_type must equal archive.event. |

| S03 | All 14 base fields must be present. |

| S04 | station_id must be a non-empty string. |

| S05 | timestamp must be a timezone-aware ISO 8601 value. |

| S06 | archived_at must be a timezone-aware ISO 8601 value. |

| S07 | Waveform records must contain all four waveform fields. |

| S08 | Storage records must not contain confirmation-only fields. |

The confirmation-only fields are waveform_stored,

storage_file, storage_status and storage_completed_at.

Required field presence does not imply that every field

must be non-null in historical records.

Unknown additional fields may be reported as warnings

rather than automatically rejected.

## Identity Validation

| Rule | Requirement |

|---|---|

| I01 | event_id must be a non-empty string. |

| I02 | New test records require a non-empty run_id. |

| I03 | sequence must be an integer, excluding Boolean values. |

| I04 | sequence must be between 1 and 999999. |

| I05 | New Run IDs contain eight uppercase hexadecimal characters. |

| I06 | Event ID must match Run ID and six-digit Sequence. |

| I07 | Records must be classified by experiment scope. |

| I08 | Conflicting or unresolved identities must be reported. |

For new offset testing experiments:

Event ID = Run ID + hyphen + six-digit Sequence

Historical Run IDs are not required to follow the new

eight-character hexadecimal convention.

## Numeric Validation

| Rule | Requirement |

|---|---|

| N01 | amplitude must be finite and non-negative. |

| N02 | Waveform sampling_rate must be finite and positive. |

| N03 | Non-null latitude must be between -90 and 90. |

| N04 | Non-null longitude must be between -180 and 180. |

| N05 | Boolean values are not accepted as numbers. |

Non-null sampling rates in amplitude records must also

be finite and positive.

Nullable metadata is permitted for historical records.

New experiment metadata must satisfy the manifest

and expected event requirements.

## Waveform Validation

| Rule | Requirement |

|---|---|

| W01 | waveform must be a non-empty array. |

| W02 | Every waveform sample must be a finite number. |

| W03 | sample_count must be a positive integer. |

| W04 | sample_count must equal the waveform length. |

| W05 | window_seconds must be finite and positive. |

| W06 | window_seconds must match sample_count / sampling_rate. |

| W07 | signal_type must satisfy the experiment data configuration. |

Boolean waveform samples are invalid.

Window duration comparisons use math.isclose with

relative tolerance 1e-9 and absolute tolerance 1e-9.

The simulated waveform generator currently supports

noise and p_wave signal types.

The validator must not assume that all future experiments

use 100 Hz sampling rates or 1000 samples.

Amplitude-only records must not contain incomplete

waveform metadata.

Amplitude and waveform peak equality is not a universal

storage schema requirement.

## Validation Profiles

The utility supports two conceptual validation profiles.

### Strict Experiment Profile

This profile applies to newly registered offset testing

experiments.

It enforces the new identifier conventions and validates

records against the target experiment configuration.

### Historical Inspection Profile

This profile supports inspection of previously archived data.

Legacy Run IDs are permitted.

Nullable historical metadata is handled explicitly.

Historical inspection does not automatically establish

compliance with new experiment requirements.

## Record Scope

The target Run ID determines the experiment scope.

Records belonging to other runs are excluded from the

target experiment counts.

Excluded records must be counted separately.

Run ID and Event ID conflicts must be investigated

rather than silently excluded.

Records with unreadable JSON or unresolved identities

must be recorded as unattributed invalid records.

Unresolved invalid records prevent an unqualified

experiment validation PASS.

## Record Classification

| Status | Meaning |

|---|---|

| VALID | In-scope record satisfies the selected validation rules. |

| INVALID | Record violates one or more validation rules. |

| EXCLUDED | Record is attributable to another run. |

Unattributed invalid records are INVALID records with

unresolved experiment scope.

A record may contain multiple validation errors.

Invalid record counts must count each record once.

## Error Information

Each validation result must retain source information:

* Relative source filename.
* Physical line number starting from one.
* Event ID when readable.
* Run ID when readable.
* Record classification.
* Validation rule identifiers.
* Error descriptions.

Complete waveform arrays must not be copied into

diagnostic error messages.

File-level errors must be distinguished from record-level

validation errors.

## Reading Strategy

The reader processes files in deterministic order.

Records are read one physical line at a time.

Invalid lines must not prevent inspection of subsequent

readable lines.

File access failures must remain visible in diagnostics.

The reader must not write to the input directory.

Validation should operate on stable evidence or

documented storage snapshots rather than files being

actively modified by Archiver workers.

## Payload Integrity

Record validation and payload integrity validation

are separate operations.

A structurally valid record may still contain an

incorrect payload.

Payload comparisons use the expected event evidence.

Numeric representation differences such as 10 and 10.0

must be handled consistently in storage projection hashing.

The exact normalization policy must be defined before

implementing payload hash comparisons.

## Limitations

The JSONL reader does not establish message completeness

without an independent expected event set.

Duplicate detection and completeness measurement

are implemented in subsequent tasks.

Schema validation does not establish physical correctness

of seismic measurements.

Reading stored files does not establish storage durability,

exactly-once processing or failure recovery guarantees.



### Implementation and Verification Results



The JSONL storage validator is implemented in

`experiments/validate_offset_storage.py`.



The implementation supports:



- Recursive and deterministic JSONL file discovery.

- Streaming binary line reading.

- Strict UTF-8 and JSON parsing.

- Archive schema validation.

- Event ID, Run ID, and sequence validation.

- Numeric and waveform consistency validation.

- Record scope and classification.

- Compact record-level and file-level diagnostics.



### Automated Unit Testing



The storage validator is tested using

`tests/test_offset_storage_validation.py`.



| Test group | Passed tests |

| --- | ---: |

| TestFixtures | 6 |

| TestFileDiscovery | 8 |

| TestJSONLReader | 12 |

| TestJSONParser | 12 |

| TestArchiveSchema | 12 |

| TestRecordIdentity | 16 |

| TestNumericValidation | 12 |

| TestWaveformValidation | 14 |

| TestRecordDiagnostics | 12 |

| TestStorageValidation | 16 |

| Total | 120 |



All 120 storage validation unit tests passed.



The evidence summary utility is tested using

`tests/test_summarize_jsonl_validation.py`.



All 20 summary validation unit tests passed.



Regression testing also confirmed that all 16 run

initialization unit tests passed.



The combined regression result was 156 out of 156

unit tests passed.



### Historical Storage Preservation



The historical storage inventory contains:



- 5 JSONL files.

- 277 physical JSONL lines.

- 2,996,883 JSONL bytes.

- 3 additional TXT files.

- 8 protected files in total.



Seven SHA-256 snapshots were compared with the

original storage baseline.



All seven snapshots matched the baseline.



The current main storage was also hashed again.

No missing, unexpected, or modified files were found.



The isolated test storage remained empty.



### Automated Evidence Summary



The evidence summary utility is implemented in

`experiments/summarize_jsonl_validation.py`.



It evaluates 12 evidence verification criteria and

generates:



`experiments/offset_results/jsonl_validation_summary.csv`



All 12 criteria passed.



The utility returns exit code 0 when all criteria

pass and exit code 1 when any criterion fails.



### Verification Evidence



Evidence files are stored under

`experiments/offset_results/`.



- `logs/jsonl_validation_unit_tests.log`

- `logs/jsonl_summary_unit_tests.log`

- `logs/run_initialization_unit_tests.log`

- `jsonl_validation_summary.csv`

- `snapshots/after_jsonl_unit_tests_main_sha256.log`



### Verification Boundaries



The evidence summary utility is specific to the

current verification baseline.



The recorded unit test results do not represent

complete source code coverage.



SHA-256 comparisons establish file content

consistency at the inspected checkpoints.



They do not establish continuous storage durability

or exactly-once processing guarantees.



Historical storage inventory does not establish

event completeness without independent expected

event evidence.



Event counting, duplicate detection, missing event

detection, and payload integrity comparison are

addressed in subsequent implementation tasks.

