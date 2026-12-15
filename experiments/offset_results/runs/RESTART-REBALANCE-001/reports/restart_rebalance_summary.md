\# Archiver Restart and Consumer Group Rebalance Evaluation



\## 1. Experiment Configuration



\- Test ID: RESTART-REBALANCE-001

\- Run ID: 1832AFE4

\- Input events: 30

\- Target input rate: 20 messages/second

\- Data mode: Waveform

\- Random seed: 42

\- Kafka partitions: 3

\- Consumer group: offset\_test\_archiver\_group

\- Offset management: Manual commit

\- Storage deduplication: Enabled

\- Fault injection: Disabled

\- Assignment strategy: Range



\## 2. Experiment Procedure



1\. Start with one Archiver consumer.

2\. Scale the Archiver service to two containers.

3\. Verify consumer group stability and partition assignment.

4\. Stop Archiver 2.

5\. Produce 30 seismic events while Archiver 2 is stopped.

6\. Verify that Archiver 1 takes over all three partitions.

7\. Restart Archiver 2.

8\. Verify consumer group stability, partition assignment, and data integrity.



\## 3. Consumer Group Results



| Stage | Members | Partition Distribution | Result |

|---|---:|---|---|

| Initial | 1 | 3 | Baseline |

| Scale-up | 2 | 1 + 2 | PASS |

| After stop | 1 | 3 | PASS |

| After restart | 2 | 1 + 2 | PASS |



After stopping Archiver 2, the remaining consumer successfully took over all three partitions. All partition offsets advanced from 40 to 50, with zero remaining consumer lag.



After restarting Archiver 2, Kafka restored the two-member consumer group and reassigned all three partitions.



\## 4. Data Integrity Results



| Metric | Result |

|---|---:|

| Expected events | 30 |

| Successfully produced events | 30 |

| Storage records | 30 |

| Matched event IDs | 30 |

| Missing events | 0 |

| Duplicate records | 0 |

| Unexpected events | 0 |

| Invalid records | 0 |

| Storage payload mismatches | 0 |

| Archive confirmations | 30 |

| Duplicate confirmations | 0 |

| Data completeness | 100% |

| Message loss | 0% |

| Final consumer lag | 0 |



Storage identity and schema validation: PASS.



Storage payload hash validation: PASS.



Archive confirmation identity validation: PASS.



\## 5. Kafka Topic Offset Results



| Topic | Before | After | Increase |

|---|---:|---:|---:|

| seismic\_raw | 120 | 150 | 30 |

| p\_wave\_results | 120 | 150 | 30 |

| archive\_events | 122 | 152 | 30 |

| alerts | 60 | 75 | 15 |



\## 6. Limitations



\- The experiment used 30 synthetic waveform events.

\- Only the Archiver consumer group was evaluated for restart and rebalance.

\- Archiver 2 exited with code 137 rather than performing a graceful shutdown.

\- Events were produced after Archiver 2 stopped.

\- Concurrent storage deduplication and failures during active writes were not evaluated.

\- Exact rebalance duration was not measured.

\- Detector and DSS outputs were checked through aggregate topic offsets, not full identity and payload validation.

\- The results do not establish exactly-once processing guarantees.



\## 7. Conclusion



The experiment successfully demonstrated automatic Kafka partition reassignment and consumer group recovery when the number of Archiver consumers changed.



The remaining Archiver processed all 30 expected events after the second container stopped. Restarting the stopped container restored the two-member consumer group without manual offset intervention.



Storage validation confirmed 100% data completeness, zero missing events, zero duplicate records, and zero payload mismatches.



Overall experiment result: PASS within the defined evaluation scope.

