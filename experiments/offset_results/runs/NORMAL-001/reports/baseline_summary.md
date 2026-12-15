\# NORMAL-001 – Normal Pipeline Baseline



\## Configuration



\- Run ID: 3DE40738

\- Messages: 30

\- Target message rate: 20 msg/s

\- Data mode: waveform

\- Seed: 42

\- Processing mode: sequential

\- Detector replicas: 1

\- Archiver replicas: 1

\- DSS replicas: 1

\- Fault mode: none

\- Manual offset commit: enabled



\## Results



| Source | Expected | Actual | Missing | Duplicates |

|---|---:|---:|---:|---:|

| Seismic Raw | 30 | 30 | 0 | 0 |

| P-wave Results | 30 | 30 | 0 | 0 |

| JSONL Storage | 30 | 30 | 0 | 0 |

| Archive Confirmations | 30 | 30 | 0 | 0 |

| Alerts | 15 | 15 | 0 | 0 |



\- Producer success rate: 100%

\- Event identity completeness: 100%

\- Message loss rate: 0%

\- Unexpected events: 0

\- Invalid storage records: 0

\- Storage payload mismatches: 0/30

\- Kafka validation: 11/11 PASS

\- Consumer lag: 0 for all tested groups



\## Detection Results



\- True Positive: 15

\- True Negative: 15

\- False Positive: 0

\- False Negative: 0



\## Conclusion



The normal pipeline baseline passed all executed checks. All expected events were processed without observed message loss or duplication. Stored seismic payloads matched the expected hashes.



This baseline will be used for comparison with before-commit and after-commit failure experiments.



The experiment validates functional correctness under a small synthetic workload. It does not establish exactly-once processing, production-level detection accuracy, complete Kafka schema validation, or system performance.

