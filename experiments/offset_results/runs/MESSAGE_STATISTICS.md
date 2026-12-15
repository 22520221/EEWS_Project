# Message Statistics Specification



## 1. Purpose



Define the counting rules for archived seismic messages

by Event ID, Run ID, validation status, and source file.



The statistics module reuses the existing JSONL validator

without modifying the production pipeline.



## 2. Input Interface



The primary input is iter_validation_results() from

experiments/validate_offset_storage.py.



Supported result types:



- RecordValidationResult

- FileValidationResult



Each record result represents one physical JSONL line.

File errors are counted separately.



## 3. Record Scope



Supported scopes:



- IN_SCOPE

- OTHER_RUN

- UNRESOLVED



IN_SCOPE records belong to or contain identity evidence

linking them to the target run.



OTHER_RUN records are excluded from target Event ID counts.



UNRESOLVED records cannot be safely attributed to a run.



Unresolved records must not be silently discarded.



## 4. Overall Statistics



| Rule | Metric |

|---|---|

| A01 | total_records |

| A02 | in_scope_records |

| A03 | excluded_records |

| A04 | unresolved_records |

| A05 | file_error_count |



Counting invariant:



total_records = in_scope_records + excluded_records + unresolved_records



File errors do not increase total_records.



## 5. Event ID Statistics



| Rule | Metric |

|---|---|

| B01 | event_id_counts |

| B02 | unique_event_ids |

| B03 | records_with_event_id |

| B04 | records_without_event_id |

| B05 | valid_event_id_counts |

| B06 | invalid_event_id_counts |



Only IN_SCOPE records contribute to target Event ID counts.



A readable Event ID is a non-empty string.



Readable IDs are preserved exactly as observed.

They are not automatically corrected or normalized.



Invalid records with readable Event IDs remain countable.



Records without readable Event IDs are counted separately.



Each occurrence contributes one count, including repeated IDs

across different JSONL files.



Counting invariants:



in_scope_records = records_with_event_id + records_without_event_id



records_with_event_id = sum(event_id_counts.values())



unique_event_ids = len(event_id_counts)



For each Event ID:



event_id_count = valid_event_id_count + invalid_event_id_count



## 6. Run ID Statistics



| Rule | Metric |

|---|---|

| C01 | target_run_id |

| C02 | run_id_counts |

| C03 | unique_run_ids |

| C04 | records_without_run_id |

| C05 | excluded_run_id_counts |



Run ID counts describe readable declared Run IDs

across all record scopes.



Declared Run IDs are not proof of valid identity.



Missing or unreadable Run IDs are counted separately.



Counting invariants:



total_records = sum(run_id_counts.values()) + records_without_run_id



unique_run_ids = len(run_id_counts)



excluded_records = sum(excluded_run_id_counts.values())



## 7. Validation Statistics



| Rule | Metric |

|---|---|

| D01 | valid_records |

| D02 | invalid_records |

| D03 | in_scope_invalid_records |

| D04 | unattributed_invalid_records |

| D05 | records_with_warnings |

| D06 | error_rule_counts |

| D07 | warning_count |

| D08 | file_error_rule_counts |



Each invalid record is counted once regardless of

the number of validation issues.



Error rule counts describe individual issue occurrences.



Record-level and file-level issues are counted separately.



Counting invariants:



total_records = valid_records + invalid_records + excluded_records



invalid_records = in_scope_invalid_records + unattributed_invalid_records



in_scope_records = valid_records + in_scope_invalid_records



unresolved_records = unattributed_invalid_records



## 8. File Statistics



| Rule | Metric |

|---|---|

| E01 | file_record_counts |

| E02 | files_with_records |

| E03 | file_error_counts |



Relative source paths identify individual files.



Files with identical names in different directories

must remain distinguishable.



Empty files do not contribute to files_with_records.



Errors without a known source path are counted globally.



Counting invariants:



total_records = sum(file_record_counts.values())



files_with_records = len(file_record_counts)



## 9. Streaming Aggregation



Process validation results incrementally.



Use counters for Event IDs, Run IDs, source paths,

validation rules, and classifications.



Do not retain raw JSONL lines or waveform arrays.



Memory usage depends on the number and size of

distinct aggregation keys.



Do not claim constant memory usage.



## 10. Output Requirements



Support deterministic JSON and CSV output.



Sort identifier keys and relative source paths.



Preserve zero counts explicitly.



Do not interpret missing evidence as zero expected messages.



Do not overwrite source JSONL files.



## 11. Error Handling



Reject invalid target Run IDs.



Count file errors separately from physical records.



Preserve partial statistics when a file cannot be fully read.



Mark statistics with file errors as incomplete.



Unexpected implementation errors must not be silently ignored.



## 12. Verification Boundaries



This module provides observed message statistics.



It does not independently determine expected Event IDs.



It does not establish message completeness,

payload integrity, recovery guarantees, or exactly-once processing.



Missing, duplicate, unexpected, and payload mismatch evaluation

will be implemented in the next validation stage.



No Kafka connection is required for storage statistics.



Production storage must remain unchanged.

