# Expected Events Specification

## Purpose

Expected events provide reference data for validating message

completeness, duplicate records, payload integrity, and recovery

behavior during offset and storage experiments.

Expected events must be prepared before messages are sent to Kafka.

## Reference Files

| File | Responsibility |

|---|---|

| expected/events.csv | Event identifiers and validation metadata |

| expected/events.jsonl | Complete original input payloads |

| templates/expected_events.template.csv | Reference CSV header |

The CSV template contains column names only.

The JSONL file contains one complete input event per line.

The original payload must be preserved and reused during replay.

## CSV Fields

| Field | Type | Description |

|---|---|---|

| event_id | String | Logical event identifier |

| run_id | String | Event stream identifier |

| sequence | Integer | Event sequence within a run |

| partition | Integer | Expected input Kafka partition |

| station_id | String | Seismic station identifier |

| timestamp | String | Original event timestamp |

| signal_type | String | Generated signal category |

| amplitude | Float | Signal amplitude |

| sampling_rate | Float | Sampling frequency |

| sample_count | Integer | Number of waveform samples |

| payload_sha256 | String | Complete input payload hash |

| storage_payload_sha256 | String | Preserved storage payload hash |

| waveform_sha256 | String | Waveform array hash |

| expected_p_wave_detected | Boolean | Expected detection result |

| expected_alert | Boolean | Expected alert generation |

| expected_alert_level | String | Expected alert severity |

## Identity Rules

- Follow the conventions defined in IDENTIFIERS.md.

- Each expected event ID must be unique within a run.

- Sequence values must start at 1.

- Sequence values must not exceed 999999.

- The event ID must match the run ID and sequence.

- Replay must preserve the original event identity.

- Retry attempts must not create additional expected logical events.

## Partition Assignment

The initial input partition strategy is round robin.

The expected partition is calculated as:

partition = (sequence - 1) % partition_count

For 30 events and 3 input partitions, each partition receives

10 expected events.

This rule applies only to the input topic.

Output topic partitions must be observed independently.

Kafka offsets are not equivalent to event sequence numbers.

## CSV Serialization

- Use UTF-8 encoding.

- Use comma-separated fields.

- Use the exact column order defined by the template.

- Represent Boolean values as true or false.

- Represent unavailable optional values as empty fields.

- Do not represent missing values as zero or false.

- Represent SHA-256 hashes as 64 lowercase hexadecimal characters.

- Preserve the original timestamp string.

- Reject duplicate column names.

- Reject duplicate expected event IDs.

## JSONL Serialization

- Use UTF-8 encoding.

- Store one JSON object per line.

- Preserve the complete original input payload.

- Reject NaN and positive or negative Infinity.

- Preserve waveform sample order.

- Do not silently discard malformed records.

- Do not regenerate timestamps when replaying stored payloads.

## Hash Calculation

Serialize the input value using Python json.dumps with:

- sort_keys=True

- separators=(",", ":")

- ensure_ascii=False

- allow_nan=False

Encode the serialized value as UTF-8.

Calculate SHA-256 and return its lowercase hexadecimal digest.

The hash is independent of JSON object key order and whitespace.

Array element order remains significant.

Numeric representations such as 1 and 1.0 may produce different hashes.

This specification uses Python JSON serialization rather than

a cross-language canonical JSON standard.

## Complete Payload Hash

The payload_sha256 field is calculated from the complete

original input event.

It is used to compare expected input events with observed

input Kafka records.

It must not be compared directly with transformed output events.

## Storage Payload Hash

The storage_payload_sha256 field is calculated from a

projection of fields that must be preserved by the Archiver.

The common fields are:

- event_id

- run_id

- sequence

- station_id

- timestamp

- latitude

- longitude

- amplitude

- sampling_rate

- channel

- data_source

For waveform events, include these additional fields:

- waveform

- sample_count

- window_seconds

- signal_type

The waveform storage projection contains 15 fields.

The amplitude-only storage projection contains 11 fields.

Required projection fields must be present.

Missing required fields must be reported as invalid records.

Do not silently replace missing fields with null.

Exclude module-specific metadata such as event_type,

schema_version, archived_at, and storage confirmation fields.

Use the same projection and hash rules for expected and

observed storage payloads.

Validate module-specific metadata separately when required.

## Waveform Hash

The waveform_sha256 field is calculated from the waveform

array only.

Preserve the original sample values and sample order.

For waveform events:

- The waveform must be a non-empty array.

- Samples must be finite numeric values.

- Boolean samples are invalid.

- Sampling rate must be positive and finite.

- Sample count must match the waveform length.

- Window duration must match sample count divided by sampling rate.

For amplitude-only events, waveform_sha256 is empty.

Waveform-specific CSV fields are empty when not applicable.

## Expected Detection

The signal_type field describes the generated signal category.

It is not automatically equivalent to the expected detection result.

Expected detection outcomes must be established before execution

using independently prepared reference cases or a documented

reference calculation.

Do not derive expected outcomes from observed Kafka results.

Record the reference method and its configuration in experiment

evidence.

Using the same detector implementation as a reference can

validate pipeline consistency but cannot independently establish

algorithm correctness.

## Expected Alerts

Expected alerts are derived from the reference detection outcome

and the configured DSS decision rules.

For the current amplitude-based severity rules:

- No detected P-wave: no alert.

- Detected P-wave with amplitude below 0.7: LOW.

- Detected P-wave with amplitude from 0.7 to below 0.9: MEDIUM.

- Detected P-wave with amplitude at least 0.9: HIGH.

The LOW rule applies only when the reference detection outcome

is valid for the configured detection method.

When expected_alert is false, expected_alert_level is empty.

When expected_alert is true, the expected alert level must

be LOW, MEDIUM, or HIGH.

The manifest expected alert count must match the number of

expected events requiring alerts.

## Expected Data Lifecycle

1\. Load the experiment manifest.

2\. Generate original input payloads.

3\. Assign expected input partitions.

4\. Calculate reference hashes.

5\. Establish expected detection and alert outcomes.

6\. Write expected CSV and JSONL files.

7\. Verify expected event counts and unique identifiers.

8\. Finalize expected results before sending messages.

9\. Record producer acknowledgements separately.

10\. Preserve expected evidence throughout execution and recovery.

## Validation Rules

Expected events are logical events rather than delivery attempts.

Report missing, duplicate, unexpected, and invalid records separately.

Report payload mismatches independently of identifier matches.

A matching event ID does not guarantee matching payload content.

An acknowledged input event is not necessarily a completed

downstream event.

Expected event files must not be modified to match observed results.

## Version Control

The CSV template may be committed to Git.

Reviewed and appropriately sized expected CSV evidence may

be committed to Git.

Generated JSONL payload files must remain outside version control.

Existing experiment evidence must not be overwritten.

## Limitations

This specification defines the expected event format and

reference comparison rules.

Automated generation, schema validation, payload projection,

and evidence comparison require separate implementation.

Matching hashes do not prove exactly-once processing,

successful recovery, or storage durability.
