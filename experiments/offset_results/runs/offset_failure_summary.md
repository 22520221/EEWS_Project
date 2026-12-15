\# Offset Commit Failure and Recovery Evaluation



\## 1. Experimental configuration



\- Messages per scenario: 30

\- Sending rate: 20 messages/second

\- Kafka partitions: 3

\- Offset management: Manual Commit

\- Processing mode: Sequential

\- Archiver replicas: 1

\- Fault trigger sequence: 4

\- Fault exit code: 99



\## 2. Experimental results



| Metric | Normal | Before Commit | After Commit |

|---|---:|---:|---:|

| Expected events | 30 | 30 | 30 |

| Successfully produced events | 30 | 30 | 30 |

| Storage records | 30 | 31 | 30 |

| Archive confirmations | 30 | 31 | 30 |

| Unique events | 30 | 30 | 30 |

| Missing events | 0 | 0 | 0 |

| Duplicate storage records | 0 | 1 | 0 |

| Duplicate confirmations | 0 | 1 | 0 |

| Unexpected events | 0 | 0 | 0 |

| Invalid storage records | 0 | 0 | 0 |

| Storage payload mismatches | 0 | 0 | 0 |

| Storage completeness (%) | 100 | 100 | 100 |

| Storage message loss (%) | 0 | 0 | 0 |



\## 3. Failure scenarios



\### Before Commit



\- Test ID: BEFORE-COMMIT-001

\- Run ID: AE06F5BD

\- Fault event: AE06F5BD-000004

\- Committed input events before failure: 3

\- Uncommitted input events: 27

\- Duplicate event: AE06F5BD-000004

\- Storage identity and schema validator: FAIL due to the expected duplicate.

\- Experimental hypothesis: Supported.



\### After Commit



\- Test ID: AFTER-COMMIT-001

\- Run ID: 23FF1B42

\- Fault event: 23FF1B42-000004

\- Committed input events before failure: 4

\- Uncommitted input events: 26

\- Duplicate events: 0

\- Storage identity and schema validator: PASS.

\- Experimental hypothesis: Supported.



\## 4. Conclusion



Manual offset commits enabled recovery without missing storage events in both tested failure scenarios. A failure before offset commit caused one duplicate storage record and one duplicate archive confirmation. A failure after offset commit did not produce duplicates.



These results are consistent with at-least-once processing behavior and motivate event-ID-based deduplication.



\## 5. Limitations



The experiments use synthetic data and controlled Archiver process failures. Full Detector and DSS payload validation was not repeated for the failure scenarios. The results do not establish system-wide exactly-once processing or durability under broker, disk, or host failures.

