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