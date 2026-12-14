# Experiment Manifest Specification

## Purpose

The experiment manifest defines the configuration, identity,

execution metadata, expected results, and validation criteria

of an individual offset or storage experiment.

Manifest schema version: 1.0

## Template

The reference template is located at:

`templates/manifest.template.json`

The template contains example values and does not represent

an executed experiment.

Each experiment receives its own manifest.json file.

## Manifest Sections

| Section | Responsibility |

|---|---|

| schema_version | Manifest format version |

| identity | Scenario ID, Test ID, and Run ID |

| description | Experiment objective |

| execution | Execution status, timestamps, and source version |

| workload | Event count, sending rate, and data generation settings |

| kafka | Broker addresses, topics, partitions, and consumer groups |

| processing | Container replicas and processing configuration |

| failure_injection | Controlled failure configuration |

| storage | Live storage location and storage format |

| expected_results | Expected event counts and reference files |

| validation | Validation criteria and validation status |

| evidence | Experiment evidence directories and report paths |

## Identity Rules

- Follow the conventions defined in IDENTIFIERS.md.

- Use one run ID per test ID.

- Replace example identifiers when initializing an experiment.

- Do not overwrite an existing experiment directory.

- Preserve event identity during message replay and recovery.

## Execution Status

| Status | Meaning |

|---|---|

| CREATED | Experiment initialized but not started |

| RUNNING | Experiment execution in progress |

| COMPLETED | Experiment execution completed |

| FAILED | Experiment execution failed |

| ABORTED | Experiment execution stopped intentionally |

Execution status is independent of validation status.

## Validation Status

| Status | Meaning |

|---|---|

| NOT_RUN | Validation has not been performed |

| PASS | Observed results satisfy the configured criteria |

| FAIL | Observed results violate the configured criteria |

A completed experiment does not necessarily pass validation.

An intentionally injected failure does not automatically mean

that the experiment has failed.

## Execution Metadata

- Record timestamps in UTC using ISO 8601.

- Record the actual Git commit used for execution.

- Populate created_at when initializing an experiment.

- Populate started_at when execution begins.

- Populate finished_at when execution ends.

- Record execution errors when applicable.

- Record runtime configuration separately in evidence snapshots.

## Default Workload

| Parameter | Default value |

|---|---|

| Message count | 30 |

| Sending rate | 20 messages per second |

| Data mode | waveform |

| Random seed | 42 |

| Sampling rate | 100 Hz |

| Window duration | 10 seconds |

| Samples per waveform | 1000 |

| Partition strategy | round_robin |

These values define the initial functional test configuration.

They are not measured performance results.

The test producer must implement the configured partition

strategy explicitly.

## Kafka Isolation

Only the dedicated offset testing topics and consumer groups

may be used by the experiment tools.

| Topic | Partitions |

|---|---|

| offset_test_seismic_raw | 3 |

| offset_test_p_wave_results | 3 |

| offset_test_archive_events | 1 |

| offset_test_alerts | 1 |

Automatic offset commits are disabled.

The earliest offset reset policy applies when no valid

committed offset is available.

Existing committed offsets must not be reset automatically.

## Processing Configuration

The default processing mode is sequential.

The process_workers field specifies the configured worker count.

In sequential mode, multiprocessing workers are not activated.

Actual container counts and processing settings must be

verified before executing an experiment.

## Failure Injection

Failure injection is disabled for the NORMAL scenario.

Failure scenarios must explicitly identify the target service,

failure point, trigger condition, failure action, and recovery action.

The manifest describes the intended failure configuration.

It does not execute failure injection by itself.

## Expected Results

Expected event counts represent logical events rather than

the number of physical delivery attempts.

The default normal-operation experiment expects:

- 30 input events.

- 30 P-wave detection results.

- 30 archived events.

- 30 archive confirmations.

The expected alert count remains null until the reference

events and expected detection outcomes are prepared.

Expected results must be established independently of the

observed pipeline output.

## Validation Criteria

The default normal-operation criteria require:

- Complete delivery of expected logical events.

- No duplicate records.

- No unexpected events.

- No invalid records.

- Matching reference payloads.

- A completeness rate of 100 percent.

Failure scenarios may define different acceptance criteria.

All observed duplicates and errors must still be reported,

even when a scenario explicitly permits them.

## Storage and Evidence Paths

The live_directory field is relative to the repository root.

The container_directory field identifies the storage path

inside the Archiver container.

Expected event files and evidence paths are relative to

the individual experiment directory.

Evidence paths must not escape the experiment directory.

Existing live storage files must be preserved.

Raw seismic payloads and generated JSONL files must remain

outside version control.

## Manifest Lifecycle

1\. Load the reference template.

2\. Assign unique experiment identifiers.

3\. Validate the experiment configuration.

4\. Create the experiment directory and manifest.

5\. Prepare expected events before sending messages.

6\. Capture the initial runtime state.

7\. Execute the configured experiment.

8\. Capture the final runtime state.

9\. Validate collected evidence.

10\. Record the final execution and validation status.

## Limitations

The manifest template defines the intended experiment

configuration only.

Runtime verification, identifier collision prevention,

configuration enforcement, failure injection, and automated

validation require separate implementation.

The manifest does not establish exactly-once processing,

message recovery, or storage durability guarantees.
