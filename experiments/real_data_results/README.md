\# Real Seismic Data Experiments 2026



\## 1. Objective



This experiment group evaluates the EEWS Big Data pipeline using real seismic waveform data collected in 2026.



The main objectives are to:



\- Collect recent earthquake events and real seismic waveforms.

\- Support multiple seismic data providers.

\- Construct reproducible real-data workloads.

\- Evaluate Kafka and Spark streaming performance.

\- Evaluate end-to-end processing, storage and alert delivery.

\- Investigate STA/LTA detection performance using suitable reference labels.



\## 2. Data Sources



| Provider | Service | Purpose |

|---|---|---|

| USGS | FDSN Event | Earthquake catalog |

| GEOFON | FDSN Station | Station metadata |

| GEOFON | FDSN Dataselect | Historical waveform data |

| GEOFON | SeedLink | Live waveform data |

| EarthScope | FDSN Station | Station metadata |

| EarthScope | FDSN Dataselect | Historical waveform data |



\## 3. Software Environment



\- Operating system: Windows

\- Python: 3.13.7

\- ObsPy: 1.5.2

\- Travel-time model: iasp91

\- Waveform format: MiniSEED

\- Event catalog format: QuakeML

\- Station metadata format: StationXML



\## 4. Earthquake Catalog Snapshot



\- Source: USGS

\- Start time: 2026-01-01T00:00:00Z

\- End time: 2026-12-16T02:50:00Z

\- Minimum magnitude: 5.0

\- Total events: 1951



Magnitude distribution:



| Magnitude range | Events |

|---|---:|

| 5.0–5.9 | 1814 |

| 6.0–6.9 | 123 |

| 7.0–7.9 | 14 |

| Total | 1951 |



\## 5. Pilot Earthquake Event



\- Event ID: us7000u6fx

\- Origin time: 2026-12-16T01:00:48.563Z

\- Latitude: 27.4159

\- Longitude: 138.920

\- Depth: 567.115 km

\- Magnitude: 5.7 mww

\- Evaluation mode: manual



\## 6. Station Discovery



| Provider | Networks | Station entries | Channels |

|---|---:|---:|---:|

| GEOFON | 1 | 13 | 15 |

| EarthScope | 12 | 76 | 84 |

| Total | 13 | 89 | 99 |



The station queries used different angular search radii: 40 degrees for GEOFON and 20 degrees for EarthScope.



Station entries represent candidate metadata records and do not necessarily correspond to unique physical stations or available waveform streams.



\## 7. Pilot Waveform



| Property | Value |

|---|---|

| Provider | EarthScope |

| Stream ID | IU.MAJO.00.BHZ |

| Start time | 2026-12-16T01:00:48.569538Z |

| End time | 2026-12-16T01:30:48.544538Z |

| Sampling rate | 40 Hz |

| Samples | 72000 |

| Sample coverage duration | 1800 seconds |

| Encoding | STEIM2 |

| File size | 93184 bytes |

| Gaps | 0 |

| Overlaps | 0 |

| Potential non-overlapping 10-second windows | 180 |



\## 8. Dataset Storage



Raw seismic data is stored locally under:



`data\_provider/data/real\_2026/`



The directory is excluded from Git version control.



The initial dataset contains four files with a total size of 5486761 bytes.



File sizes and SHA-256 fingerprints are recorded in `dataset\_fingerprints.csv`.



\## 9. Validation Results



RD1 completed 15 out of 15 manual validation checks.



Detailed observations are recorded in `source\_validation.csv`.



\## 10. Planned Dataset Scale



| Dataset | Events | Stations per event | Target windows |

|---|---:|---:|---:|

| PILOT | 5 | 5 | 1500 |

| SMALL | 50 | 10 | 30000 |

| MEDIUM | 200 | 10 | 120000 |

| LARGE | 500 | 20 | 600000 |

| FULL | 1951 | 20 | 2341200 |



These values are collection targets, not completed measurements. Actual dataset sizes depend on waveform availability, station selection and quality validation.



\## 11. Limitations



\- Only one historical waveform stream has been downloaded and validated during RD1.

\- GEOFON historical waveform downloading has not yet been validated in RD1.

\- Station metadata availability does not guarantee waveform availability.

\- Catalog parameters may be revised by data providers.

\- TauP travel times are theoretical predictions, not verified P-wave arrival labels.

\- The current pilot does not establish earthquake detection accuracy.

\- Historical replay must be distinguished from live seismic streaming.

\- Generated alerts are research outputs and are not official earthquake warnings.

\- Storage estimates from one compressed waveform may not generalize to other stations.



\## 12. Current Status



RD1: Completed.



Next stage: RD2 — automated event-based station selection and waveform collection planning.

## RD2 – Automated Historical Station Selection

Validation date: 2026-12-16

| Metric | Result |
|---|---:|
| Raw USGS catalog events | 1951 |
| Eligible earthquake events | 1950 |
| Excluded non-earthquake events | 1 |
| PILOT events | 5 |
| Event-provider pairs | 10 |
| Positive cache files | 8 |
| Negative cache files | 2 |
| Station entries | 1498 |
| Raw channel entries | 1595 |
| Accepted candidates | 1552 |
| Rejected candidates | 43 |
| Valid predicted arrivals | 1552 |
| Primary requests | 25 |
| Backup requests | 50 |
| Expected primary samples | 492000 |
| Expected primary windows | 1500 |
| Resume processing time (seconds) | 2.824 |
| Resume API attempts | 0 |
| Unit tests passed | 62/62 |
| End-to-end validation | PASS |
| Manifest reproducibility | PASS |

Collection manifest SHA-256:

`66d35c213179c25b76aae8f64d9ccd861355ae53774fff1e2e792536ce0c9858`

The pipeline successfully generated a reproducible collection manifest using real seismic station metadata from GEOFON and EarthScope.

Station selection prioritizes predicted P-wave arrival time. The collection window is 600 seconds, including 120 seconds before and 480 seconds after the predicted arrival.

Limitations: predicted arrivals are not ground-truth phase labels. Expected samples and windows represent collection targets rather than downloaded waveform data. Full-scale collection and waveform quality validation remain pending.

## RD4 – Historical Waveform Collection

### Final Dataset: REAL-2026

| Metric | Result |
|---|---:|
| Earthquake events | 34 |
| Waveform files | 266 |
| EarthScope waveforms | 239 |
| GEOFON waveforms | 27 |
| Raw seismic samples | 5,646,000 |
| Expected 10-second windows | 15,960 |
| Cumulative waveform duration | 44.33 hours |
| MiniSEED storage | 12.2842 MiB |
| SHA-256 integrity verification | PASS |

### Sampling Rate Distribution

- 20 Hz: 88 waveforms.
- 40 Hz: 125 waveforms.
- 50 Hz: 53 waveforms.

### Implemented Features

- Automated historical waveform collection using FDSN services.
- MiniSEED storage with original sampling rates.
- Waveform validation and SHA-256 verification.
- Primary and backup station selection.
- Provider fallback.
- Positive and negative caching.
- Resume support and disk-space protection.
- Metadata and waveform provenance tracking.

### Limitations

The PILOT profile was completed successfully. The SMALL collection was manually stopped due to time constraints. MEDIUM, LARGE, and FULL profiles remain supported by configuration but were not executed.

Some waveform requests returned HTTP 204 or HTTP 403. Waveforms failing sampling-rate or sample-count validation were excluded.

The dataset statistics represent collected waveform records before cross-event temporal deduplication. Predicted P-wave arrivals are theoretical estimates rather than independently verified ground-truth labels.

### Final Status

RD4 completed under the reduced experimental scope. The collected dataset will be used for preprocessing, Kafka replay, end-to-end integration, and distributed processing experiments.

## RD5 – Historical Waveform Preprocessing

### Preprocessing Results

| Metric | Result |
|---|---:|
| Input waveforms | 266 |
| Valid waveforms | 266 |
| Rejected waveforms | 0 |
| Input samples | 5,646,000 |
| Candidate windows | 15,960 |
| Overlapping windows removed | 868 |
| Samples in removed windows | 358,500 |
| Output windows | 15,092 |
| Output samples | 5,287,500 |
| Earthquake events | 34 |
| Unique stations | 129 |
| Unique channels | 129 |
| Cumulative duration | 41.9222 hours |
| JSONL size | 45.7755 MiB |
| Data accounting | PASS |
| Preprocessing status | PASS |

### Output Distribution

- EarthScope: 13,472 windows.
- GEOFON: 1,620 windows.
- 20 Hz: 5,153 windows.
- 40 Hz: 7,126 windows.
- 50 Hz: 2,813 windows.

### Preprocessing Method

- MiniSEED integrity verification using SHA-256.
- Waveform continuity, sampling rate, and sample-count validation.
- Station coordinate extraction from StationXML.
- Fixed 10-second window segmentation.
- Temporal overlap removal for identical NSLC identifiers.
- Preservation of raw seismic counts and original sampling rates.
- JSON schema standardization and provenance tracking.

### Output Dataset

`data_provider/data/real_2026/processed/real_2026_windows.jsonl`

SHA-256:

`4b6ed372fec6e62cdd0c9f3750e853a23f6a59e0d43b18896f973c3807f3a854`

### Limitations

Entire overlapping windows are discarded, which may also remove some non-overlapping samples. No physical amplitude calibration or resampling was performed. Ground-truth P-wave labels remain unavailable.

Compatibility with the downstream Kafka and Spark pipelines will be evaluated in subsequent experiments.

### Final Status

RD5 preprocessing: PASS.

## RD6 – Historical Seismic Replay Workloads

### Workload Configuration

| Workload | Target Rate (msg/s) | Duration (s) | Expected Messages |
|---|---:|---:|---:|
| RW1 | 20 | 60 | 1,200 |
| RW2 | 100 | 60 | 6,000 |
| RW3 | 300 | 60 | 18,000 |
| RW4 | 500 | 60 | 30,000 |
| RW5 | 1,000 | 60 | 60,000 |

### Functional Replay Test

| Metric | Result |
|---|---:|
| Run ID | E67999B07373 |
| Dataset windows | 15,092 |
| Workload | RW1 |
| Target duration | 10 seconds |
| Expected messages | 200 |
| Acknowledged messages | 200 |
| Failed messages | 0 |
| Unique source windows | 200 |
| Repeated source windows | 0 |
| Unique stations | 91 |
| Actual duration | 10.0037 seconds |
| Throughput | 19.9925 msg/s |
| Observed average ACK latency | 51.7352 ms |
| Observed maximum ACK latency | 200.7967 ms |
| EarthScope messages | 172 |
| GEOFON messages | 28 |
| Kafka end offset total | 200 |
| Status | PASS |

### Kafka Partition Distribution

| Partition | Producer ACK | Kafka End Offset |
|---|---:|---:|
| 0 | 58 | 58 |
| 1 | 63 | 63 |
| 2 | 79 | 79 |
| Total | 200 | 200 |

### Implemented Features

- Configurable historical seismic replay workloads.
- Dataset SHA-256 and unique window ID verification.
- Deterministic replay ordering using seed 42.
- Unique message IDs and run IDs.
- Configurable Kafka destination topic.
- Asynchronous Kafka publishing and idempotence.
- Station-based partitioning.
- Original waveform and provenance preservation.
- Replay performance statistics.

### Limitations

Replay rates represent controlled experimental workloads rather than natural seismic data generation rates. Repeated source windows are not additional unique seismic observations.

Observed ACK latency is not end-to-end processing latency. The functional test validated RW1 for 10 seconds. Higher workload rates and downstream processing remain to be evaluated.

### Final Status

RD6 functional replay test: PASS.

## RD7 – End-to-End Evaluation with Real Seismic Data

### Experimental Configuration

- Dataset: REAL-2026
- Run ID: BDAD13AE0CBD
- Workload: RW2
- Random seed: 42
- Target throughput: 100 messages/s
- Target duration: 60 seconds
- Expected messages: 6,000
- Unique source windows: 6,000
- Unique seismic stations: 129
- EarthScope messages: 5,320
- GEOFON messages: 680
- Detector processing mode: Sequential
- Detector replicas: 1
- Archiver replicas: 1
- DSS replicas: 1
- WebSocket replicas: 1
- Archiver deduplication: Enabled

### Throughput and Data Integrity

| Metric | Result |
|---|---:|
| Acknowledged messages | 6,000 |
| Failed messages | 0 |
| Elapsed time (s) | 60.0101 |
| Throughput (msg/s) | 99.9832 |
| Detector results | 6,000 |
| Archive events | 6,000 |
| Stored event records | 6,000 |
| DSS alerts | 1,547 |
| Missing messages | 0 |
| Duplicate messages | 0 |
| Unexpected messages | 0 |
| Message loss | 0% |
| Final consumer lag | 0 |

### End-to-End Latency

All latency values are measured in milliseconds.

| Metric | Producer to Alert | Producer to Archive |
|---|---:|---:|
| Samples | 1,547 | 6,000 |
| Average | 2390.6718 | 137550.5129 |
| Minimum | 4.766 | 245.381 |
| P95 | 9086.289 | 329841.906 |
| Maximum | 12972.338 | 354672.473 |
| Negative samples | 0 | 0 |

### Detection and Alert Verification

- Detection method: Classic STA/LTA
- Detection threshold: 3.5
- Triggered windows: 1,547
- Trigger rate: 25.7833%
- EarthScope alerts: 1,378
- GEOFON alerts: 169
- All alerts classified as UNVERIFIED.
- No alerts classified as official earthquake warnings.
- Alert event IDs matched the triggered detector event IDs.

### Findings

The asynchronous Kafka-based architecture successfully processed 6,000 historical seismic waveform windows without missing or duplicate event IDs in the evaluated stages.

The producer maintained approximately 100 messages per second. The archiver accumulated a substantial backlog, while the detection and alert branches continued processing independently.

The average producer-to-archive latency was approximately 57.54 times higher than the average producer-to-alert latency, indicating a storage bottleneck under the tested configuration.

### Limitations

- The evaluation used a single RW2 execution.
- Historical replay does not reproduce natural earthquake arrival timing.
- Latency is measured from replay timestamps rather than actual earthquake occurrence times.
- Producer-to-alert latency excludes WebSocket transmission and browser rendering.
- The archiver stores event metadata rather than complete waveform samples.
- STA/LTA trigger rate does not represent earthquake detection accuracy.
- The dashboard WebSocket connection was confirmed, but browser-side alert delivery was not independently verified during this run.
- The root cause of the storage bottleneck requires further investigation.

### Verification Result

- Verification script: experiments/verify_rd7.py
- Result file: experiments/real_data_results/rd7/verification_RW2.json
- All automated verification checks: PASS