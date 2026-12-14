# Experiment Identifier Conventions

## Identifier Types

| Identifier | Purpose | Example |
|---|---|---|
| Scenario ID | Identifies a test scenario | NORMAL |
| Test ID | Identifies an individual experiment | NORMAL-001 |
| Run ID | Identifies a generated event stream | A7F29C10 |
| Event ID | Identifies a logical event | A7F29C10-000001 |
| Sequence | Identifies an event position within a run | 1 |

## Scenario IDs

| Scenario ID | Description |
|---|---|
| NORMAL | Normal operation without injected failures |
| PROCESS-FAIL | Message processing failure |
| BATCH-FAIL | Batch processing failure |
| SEND-FAIL | Kafka output delivery failure |
| STORAGE-FAIL | JSONL storage failure |
| PRE-COMMIT | Failure before offset commit |
| POST-COMMIT | Failure after offset commit |
| RESTART | Consumer restart |
| REBALANCE | Consumer group rebalance |
| DUPLICATE | Duplicate message validation |
| RECOVERY | Combined recovery validation |

Scenario IDs use uppercase ASCII letters, digits, and hyphens.

## Test ID Format

Format: SCENARIO-ID-NNN

Examples:

- NORMAL-001
- NORMAL-002
- PRE-COMMIT-001
- REBALANCE-001

The numeric suffix ranges from 001 to 999.

Each test ID identifies a separate experiment directory.

Existing test IDs must not be reused or overwritten, including failed experiments.

## Run ID Format

A run ID contains eight uppercase hexadecimal characters.

Examples:

- A7F29C10
- B8D31E25

Generation example:

```python
import uuid

run_id = uuid.uuid4().hex[:8].upper()
```

Generated run IDs must be checked against previously registered run IDs.

The initial experiment design uses one run ID per test ID.

## Event ID Format

Format: RUN-ID-SSSSSS

The sequence starts at 1 and must not exceed 999999.

Generation example:

```python
event_id = f"{run_id}-{sequence:06d}"
```

Examples:

- A7F29C10-000001
- A7F29C10-000002
- A7F29C10-000003

## Identity Preservation

- Preserve the original run ID during message replay.
- Preserve the original event ID during message replay.
- Preserve the original sequence during message replay.
- Do not generate new event IDs when retrying the same logical event.
- Do not generate new run IDs when restarting a consumer.
- Use a new test ID and run ID for an independent experiment.
- Preserve event identity across Detector, Archiver, and DSS processing.
- Treat repeated event IDs as potential duplicate records.

## Compatibility

These conventions apply to new offset and storage validation experiments.

Existing baseline and scaling experiment identifiers remain unchanged.

Identifier conventions support message traceability and duplicate detection but do not provide automatic deduplication or exactly-once processing.