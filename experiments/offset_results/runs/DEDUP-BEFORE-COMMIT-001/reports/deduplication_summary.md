\# Storage Deduplication Evaluation



\## 1. Objective



Evaluate whether event-ID-based deduplication prevents duplicate storage records when the Archiver fails before committing Kafka offsets and subsequently recovers.



\## 2. Experimental Configuration



\- Test ID: DEDUP-BEFORE-COMMIT-001

\- Run ID: 0EF0FA16

\- Input events: 30

\- Target producer rate: 20 messages/second

\- Input partitions: 3

\- Archiver replicas: 1

\- Storage format: JSONL

\- Offset management: Manual commit

\- Deduplication: Enabled

\- Failure point: Before offset commit

\- Failure sequence: 4

\- Failure event: 0EF0FA16-000004

\- Failure exit code: 99



\## 3. Implementation



The deduplication mechanism searches existing JSONL files using the event ID. A file lock protects the lookup and write operations.



If an event already exists with matching payload data, the Archiver returns the existing storage path without writing another record.



Archive confirmations are still published before committing Kafka offsets.



\## 4. Experimental Results



| Metric | Without Deduplication | With Deduplication |

|---|---:|---:|

| Input events | 30 | 30 |

| Storage records | 31 | 30 |

| Unique event IDs | 30 | 30 |

| Duplicate storage records | 1 | 0 |

| Missing events | 0 | 0 |

| Unexpected events | 0 | 0 |

| Invalid records | 0 | 0 |

| Payload mismatches | 0 | 0 |

| Archive confirmations | 31 | 31 |

| Duplicate confirmations | 1 | 1 |

| Completeness (%) | 100 | 100 |

| Message loss (%) | 0 | 0 |

| Consumer lag after recovery | 0 | 0 |

| Storage validation | FAIL | PASS |



\## 5. Recovery Evidence



The Archiver successfully detected the replayed event:



`DEDUPLICATION\_HIT | Event ID: 0EF0FA16-000004`



All three input partitions reached committed offset 40 with zero consumer lag.



SHA-256 verification of all 30 stored payloads found no mismatches.



The archive confirmation topic contained 31 records representing 30 unique events. The failure-triggering event appeared twice.



\## 6. Limitations



\- The initial Docker container recreation failed. Input events were queued before the new Archiver started.

\- The offset snapshot immediately after fault injection was unavailable because Kafka was temporarily unreachable.

\- Detector and DSS containers exited with code 255 and were subsequently restarted. The root cause was not established.

\- Concurrent deduplication across multiple Archiver containers was not evaluated.

\- Scanning JSONL files introduces additional processing overhead.

\- Archive confirmation duplicates remain possible.

\- Full pipeline identity and payload validation was outside the scope of this experiment.

\- The experiment does not establish exactly-once processing or performance improvements.



\## 7. Conclusion



Event-ID-based deduplication successfully eliminated the observed duplicate storage record during Archiver recovery.



Storage completeness remained at 100%, with zero missing events and zero payload mismatches.



The experimental objective of preventing duplicate storage records was achieved under the tested failure scenario. Kafka processing remains at-least-once, and archive confirmation deduplication requires further improvement.

