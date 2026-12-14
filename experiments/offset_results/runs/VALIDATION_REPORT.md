# Validation Report Specification

## Purpose

Validation reports provide structured evidence for evaluating

message completeness, duplicate records, payload integrity,

and recovery behavior during offset and storage experiments.

The validation result is independent of the execution status

recorded in the experiment manifest.

A completed experiment does not automatically imply a

successful validation result.

## Report Files

| File | Responsibility |

|---|---|

| reports/summary.csv | Source-level validation metrics |

| reports/validation.json | Structured validation results and details |

| reports/validation.log | Human-readable validation diagnostics |

| templates/validation_summary.template.csv | CSV header template |

| templates/validation.template.json | JSON report template |

All report paths are relative to the experiment run directory.

## Validation Sources

| Source | Description |

|---|---|

| seismic_raw | Original input Kafka records |

| p_wave_results | P-wave detection results |

| storage_events | Actual archived JSONL records |

| archive_events | Archive confirmation records |

| alerts | DSS alert records |

The storage_events source represents persisted JSONL records,

not a Kafka topic.

Archive confirmations must not replace direct storage validation.

## JSON Report Structure

| Section | Description |

|---|---|

| schema_version | Validation report schema version |

| identity | Scenario ID, Test ID, and Run ID |

| validation | Overall validation status and metadata |

| criteria | Validation rules copied from the manifest |

| sources | Validation results for each required source |

| source_result_template | Reusable source result structure |

| evidence | Relative evidence file paths |

| diagnostics | Warnings, errors, and excluded records |

The source_result_template section belongs to the template only.

When generating a report, copy its structure into each source

and remove the source_result_template section from the report.

Unmeasured values must remain null rather than zero.

## CSV Fields

| Field | Description |

|---|---|

| scenario_id | Experiment scenario identifier |

| test_id | Experiment test identifier |

| run_id | Event stream identifier |

| source | Validation source name |

| expected_records | Number of expected logical events |

| actual_records | Number of observed in-scope records |

| unique_event_ids | Number of distinct readable event IDs |

| matched_event_ids | Number of expected IDs observed |

| missing_event_ids | Number of expected IDs not observed |

| duplicate_event_ids | Number of IDs appearing more than once |

| duplicate_records | Number of excess records with repeated IDs |

| unexpected_event_ids | Number of observed IDs outside the expected set |

| invalid_records | Number of in-scope invalid records |

| payload_mismatch_records | Number of records failing content comparison |

| valid_expected_event_ids | Number of expected IDs with a valid matching record |

| completeness_percent | Identifier-based completeness |

| valid_completeness_percent | Valid content-based completeness |

| message_loss_percent | Percentage of missing expected IDs |

| status | Source validation status |

The CSV summary contains one row per required validation source.

Use UTF-8 encoding and the exact template column order.

Represent unavailable values as empty CSV fields.

## Expected Record Counts

Expected record counts must be derived from finalized expected

event files and the experiment manifest.

The default workload contains 30 input events.

The expected input, detection, storage, and archive confirmation

counts are each 30 for the default workload.

Expected alert records are derived from the reference alert

outcomes defined in EXPECTED_EVENTS.md.

An unknown expected alert count must not be treated as zero.

## Record Scope

Validate records belonging to the current experiment Run ID.

Kafka records must be collected within the documented

per-partition offset ranges.

Storage records must be collected from the documented

storage files or snapshots.

Records from identifiable unrelated runs are excluded from

source metrics and counted in diagnostics.

Records with conflicting identifiers must be reported as invalid

or unresolved rather than silently excluded.

Malformed records that cannot be attributed to a Run ID must

be reported separately as unattributed invalid records.

Unresolved records within the required evidence scope prevent

a successful validation result.

## Metric Definitions

Let E be the set of expected event IDs for a source.

Let A be the set of readable event IDs from in-scope records.

Let c(i) be the number of occurrences of event ID i.

Let V be the subset of expected IDs having at least one valid

record with matching required content.

The metrics are defined as:

- expected_records = size of E

- actual_records = number of in-scope observed records

- unique_event_ids = size of A

- matched_event_ids = size of the intersection of E and A

- missing_event_ids = size of E minus A

- duplicate_event_ids = number of IDs with c(i) greater than 1

- duplicate_records = sum of max(0, c(i) - 1)

- unexpected_event_ids = size of A minus E

- valid_expected_event_ids = size of V

In-scope records without a readable event ID contribute to

actual_records and invalid_records but not to unique_event_ids.

Invalid records and payload mismatches must be counted

separately.

A record may contribute to more than one error category.

Do not sum overlapping error categories as a count of

distinct erroneous records.

## Percentage Calculations

When expected_records is greater than zero:

completeness_percent =

    matched_event_ids / expected_records \* 100

valid_completeness_percent =

    valid_expected_event_ids / expected_records \* 100

message_loss_percent =

    missing_event_ids / expected_records \* 100

When expected_records is zero, all three percentages are null

in JSON and empty in CSV.

Use unrounded values for validation decisions.

Display percentages with up to two decimal places in summaries.

## Duplicate Detection

Count repeated logical event IDs independently of Kafka offsets,

storage filenames, worker identifiers, and delivery attempts.

An event ID appearing three times contributes one duplicate

event ID and two excess duplicate records.

Matching payload content does not remove the duplicate condition.

A valid duplicate does not compensate for a missing event.

## Source-Specific Content Validation

For seismic_raw:

- Validate event identity and required input fields.

- Validate the expected input partition.

- Compare the complete input payload hash.

For p_wave_results:

- Validate event identity and preserved source metadata.

- Validate the configured detection method and required fields.

- Compare the detection result with the reference outcome.

For storage_events:

- Validate the required storage record structure.

- Compare the storage payload projection hash.

- Compare the waveform hash when applicable.

- Validate waveform length and sampling metadata.

For archive_events:

- Validate event identity and preserved source metadata.

- Validate the storage confirmation status.

- Validate waveform_stored against the expected data mode.

- Validate the storage file reference.

- Check consistency with the actual storage evidence.

For alerts:

- Validate event identity and alert identity.

- Validate preserved source metadata.

- Validate the reference detection outcome.

- Compare the expected alert level.

Do not require transformed output events to match the complete

original input payload hash.

Generated processing timestamps must be validated separately

rather than compared with the original input timestamp.

## Validation Criteria

Copy the following criteria from the experiment manifest:

- require_complete_events

- allow_duplicate_events

- allow_unexpected_events

- allow_invalid_records

- require_payload_match

- minimum_completeness_percent

When require_complete_events is true, no expected event ID

may be missing.

When allow_duplicate_events is false, duplicate records

must be zero.

When allow_unexpected_events is false, unexpected event IDs

must be zero.

When allow_invalid_records is false, invalid records must be zero.

When require_payload_match is true, payload mismatches must

be zero.

For non-empty expected sets, identifier-based completeness

must meet the configured minimum completeness percentage.

When payload matching is required, valid completeness must

also meet the configured minimum.

Allowed error categories must still be reported.

Relaxed criteria must be explicitly defined before execution.

## Zero Expected Events

A source with zero expected events may pass validation when

the evidence has been collected successfully and all applicable

criteria are satisfied.

Under the default strict criteria, any observed in-scope record

in such a source prevents a PASS result.

Undefined percentage values must not cause division by zero.

A missing evidence file or failed source collection must not

be interpreted as an empty source.

## Validation Status

Supported validation statuses are:

- NOT_RUN

- PASS

- FAIL

NOT_RUN means that validation has not been completed.

PASS means that validation has been completed and all

applicable criteria have been satisfied.

FAIL means that validation detected a criterion violation

or could not establish a successful result due to an error.

An incomplete or unavailable source must never be marked PASS.

The overall result is PASS only when every required source

has passed and no unresolved evidence errors remain.

## Detailed Results

The details section contains:

- missing_ids

- duplicate_ids

- unexpected_ids

- invalid_record_details

- payload_mismatch_details

Store duplicate_ids as a mapping from event ID to its total

observed occurrence count.

Include source locations when available.

For Kafka records, include topic, partition, and offset.

For storage records, include relative filename and line number.

Include error descriptions without copying complete waveform

payloads into report details.

## Diagnostics

The diagnostics section contains:

- unattributed_invalid_records

- excluded_other_run_records

- warnings

- errors

Diagnostic counts must not silently replace source-level metrics.

Count each excluded or unattributed record once per source

observation.

Record evidence collection failures explicitly.

Warnings must be reviewed to determine whether they indicate

unresolved evidence errors.

## Validation Log

The validation log should record:

- Scenario ID, Test ID, and Run ID

- Validation start and finish timestamps

- Validator version

- Evidence collection scope

- Expected and actual record counts

- Source-level validation results

- Missing and duplicate event information

- Invalid record and payload mismatch information

- Diagnostic warnings and errors

- Overall validation status

Use UTC timestamps in ISO 8601 format.

Do not include credentials or complete waveform arrays.

## Report Lifecycle

1\. Load the experiment manifest.

2\. Load and validate the expected event files.

3\. Establish the evidence collection scope.

4\. Read actual Kafka and storage records.

5\. Classify records by source and experiment identity.

6\. Calculate identifier-based metrics.

7\. Validate source-specific record content.

8\. Calculate valid completeness metrics.

9\. Evaluate the configured validation criteria.

10\. Generate CSV, JSON, and log reports.

11\. Record the final validation status in the manifest.

Preserve existing experiment evidence.

Do not modify expected data to match observed results.

## Version Control

Report templates may be committed to Git.

Reviewed and appropriately sized validation reports may

be committed to Git.

Raw Kafka payloads and generated JSONL files must remain

outside version control.

Do not commit credentials or sensitive configuration values.

## Limitations

This specification defines report formats, metrics, and

validation rules.

The templates do not perform automated validation.

The initial metric tests use independent synthetic data.

Runtime evidence collection and source-specific validation

require separate implementation and testing.

A successful validation result applies only to the observed

experiment scope.

It does not prove exactly-once processing, general failure

recovery guarantees, or physical storage durability.
