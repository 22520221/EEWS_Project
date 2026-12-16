# REAL-2026: Distributed Seismic Data Processing Research Report

## 1. Research Overview

### 1.1. Research Background

Earthquake Early Warning Systems (EEWS) require efficient processing of continuous seismic data from geographically distributed monitoring stations. Increasing the number of stations and the volume of seismic waveforms introduces challenges related to processing throughput, communication latency, resource consumption, and system scalability.

This project investigates an event-driven seismic data processing architecture using Apache Kafka, Python, and Apache Spark Structured Streaming.

### 1.2. Research Gap

The research focuses on the potential limitations of single-host Python-based seismic data ingestion when processing increasing volumes of waveform data.

The proposed approach evaluates whether distributed stream processing can improve ingestion performance while maintaining message integrity.

### 1.3. Research Objectives

- Integrate historical seismic waveforms from real seismic data providers.
- Develop automated data collection, preprocessing, and replay mechanisms.
- Implement an asynchronous Kafka-based processing architecture.
- Compare Python ingestion with Spark Structured Streaming.
- Evaluate throughput, latency, resource consumption, and message integrity.
- Identify practical scalability limitations under constrained hardware resources.

## 2. System Architecture

### 2.1. Architectural Components

| Component | Technology | Responsibility |
|---|---|---|
| Data Provider | Python, ObsPy | Seismic data collection and replay |
| Message Broker | Apache Kafka | Asynchronous event communication |
| Python Ingestion | Python | Baseline validation and normalization |
| Distributed Ingestion | Spark Structured Streaming | Distributed validation and normalization |
| P-wave Detector | Python, STA/LTA | Seismic signal trigger detection |
| Archiver | Python, JSONL | Persistent metadata storage |
| Decision Support System | Python | Rule-based alert generation |
| WebSocket Server | Python, WebSocket | Real-time alert transmission |
| Dashboard | Web technologies | Alert visualization |
| Deployment | Docker Compose | Container orchestration |

### 2.2. Logical Data Flow

The integrated architectural design consists of the following processing stages:

```text
EarthScope / GEOFON
         |
         v
Historical Waveform Collection
         |
         v
Preprocessing and Deduplication
         |
         v
Historical Replay Producer
         |
         v
Kafka: seismic_ingestion
         |
         v
Python / Spark Structured Streaming
         |
         v
Kafka: seismic_raw
         |
         v
P-wave Detector
         |
         v
Kafka: p_wave_results
         |
         +-------------------------+
         |                         |
         v                         v
      Archiver                    DSS
         |                         |
         v                         v
Kafka: archive_events        Kafka: alerts
         |                         |
         v                         v
 Metadata Storage           WebSocket Server
                                   |
                                   v
                              Web Dashboard
```

The architecture uses asynchronous communication to reduce direct dependencies between processing components.

The complete architecture represents the integrated system design. RD7 evaluated the backend detection, archival, and alert pipeline, while RD8 independently evaluated the ingestion subsystem. These experiments did not constitute a single full-system benchmark covering every component.

### 2.3. Distributed Processing

Spark Structured Streaming performs message validation, normalization, and partitioning before publishing processed records to Kafka.

Two Spark configurations were evaluated:

- Spark with one worker.
- Spark with two workers.

Each worker was deployed in a separate Docker container on the same physical machine. Consequently, the experiments evaluate logical distributed processing rather than physical multi-machine scalability.

## 3. REAL-2026 Dataset

### 3.1. Data Sources

The dataset was constructed from historical seismic observations obtained from:

- EarthScope FDSN services.
- GEOFON FDSN services.
- USGS earthquake event catalogue.

The earthquake catalogue was used to identify historical events and support automated station selection.

### 3.2. Data Collection and Preprocessing

The preparation workflow includes:

1. Earthquake catalogue retrieval.
2. Seismic station metadata retrieval.
3. P-wave travel-time estimation.
4. Automated station selection.
5. Historical MiniSEED waveform collection.
6. Waveform integrity validation.
7. Segmentation into ten-second windows.
8. Removal of overlapping waveform windows.
9. Conversion to structured JSONL records.

Original sampling rates and raw seismic sample values were preserved. The dataset does not contain independently verified P-wave detection labels.

### 3.3. Dataset Characteristics

| Metric | Value |
|---|---:|
| Collected waveforms | 266 |
| Valid waveforms | 266 |
| Rejected waveforms | 0 |
| Earthquake events | 34 |
| Unique seismic stations | 129 |
| Original samples | 5,646,000 |
| Candidate windows | 15,960 |
| Removed overlapping windows | 868 |
| Final waveform windows | 15,092 |
| Final samples | 5,287,500 |
| Window duration | 10 seconds |
| Cumulative signal duration | 41.9222 hours |
| Processed dataset size | 45.7755 MiB |

The cumulative signal duration represents the sum of waveform window durations across stations, not continuous elapsed observation time.

### 3.4. Data Provider Distribution

| Provider | Waveform windows |
|---|---:|
| EarthScope | 13,472 |
| GEOFON | 1,620 |
| Total | 15,092 |

### 3.5. Sampling Rate Distribution

| Sampling rate | Waveform windows |
|---|---:|
| 20 Hz | 5,153 |
| 40 Hz | 7,126 |
| 50 Hz | 2,813 |

### 3.6. Dataset Integrity

The processed dataset was validated using sample accounting, window accounting, and SHA-256 verification.

Dataset SHA-256:

```text
4b6ed372fec6e62cdd0c9f3750e853a23f6a59e0d43b18896f973c3807f3a854
```

The dataset represents a collected subset of seismic observations in 2026 rather than a comprehensive global dataset.

## 4. Experimental Methodology

### 4.1. Historical Replay Workloads

| Workload | Target rate (msg/s) | Configured duration (s) | Target messages |
|---|---:|---:|---:|
| RW1 | 20 | 60 | 1,200 |
| RW2 | 100 | 60 | 6,000 |
| RW3 | 300 | 60 | 18,000 |
| RW4 | 500 | 60 | 30,000 |
| RW5 | 1,000 | 60 | 60,000 |

The formal backend evaluation used RW2. The distributed ingestion comparison used RW3.

RW4 and RW5 were defined but were not included in the final experimental scope.

Historical replay uses deterministic randomization with seed 42. When the requested message count exceeds the available dataset windows, source windows are reused.

Each RW3 experiment reused 2,908 windows. Reused windows do not represent additional independent seismic observations.

### 4.2. Evaluation Metrics

- Throughput: received messages divided by measured processing duration.
- Average latency: arithmetic mean of observed message delivery latency.
- P95 latency: 95th percentile of observed latency.
- Message loss rate: missing expected messages divided by expected messages.
- Duplicate messages: repeated message identifiers.
- Payload integrity: comparison of selected input and output waveform and metadata fields.
- CPU utilization: host-level processor utilization.
- Memory utilization: host-level memory consumption.
- Speedup: measured throughput divided by Python baseline throughput.

Historical replay timestamps are used for processing latency measurements. These measurements do not represent actual earthquake-origin-to-warning latency.

## 5. Backend Pipeline Evaluation

### 5.1. Experimental Configuration

- Workload: RW2.
- Target rate: 100 messages per second.
- Expected messages: 6,000.
- Run ID: BDAD13AE0CBD.
- Detection method: classic STA/LTA.
- STA window: 0.5 seconds.
- LTA window: 5 seconds.
- Detection threshold: 3.5.

### 5.2. Message Integrity

| Processing stage | Expected | Received | Missing | Duplicates |
|---|---:|---:|---:|---:|
| Raw seismic messages | 6,000 | 6,000 | 0 | 0 |
| Detector results | 6,000 | 6,000 | 0 | 0 |
| Archive events | 6,000 | 6,000 | 0 | 0 |
| Storage records | 6,000 | 6,000 | 0 | 0 |
| Alerts | 1,547 | 1,547 | 0 | 0 |

All evaluated stages passed message integrity verification.

### 5.3. Detection and Alert Results

- Detection triggers: 1,547.
- Detection trigger rate: 25.7833%.
- EarthScope alerts: 1,378.
- GEOFON alerts: 169.

All evaluated alerts were classified as UNVERIFIED and were not presented as official earthquake warnings.

The detection trigger rate is not a measure of detection accuracy.

### 5.4. Pipeline Latency

| Metric | Producer to alert | Producer to archive |
|---|---:|---:|
| Average latency (s) | 2.3907 | 137.5505 |
| P95 latency (s) | 9.0863 | 329.8419 |
| Maximum latency (s) | 12.9723 | 354.6725 |

Archive processing exhibited substantially higher latency than alert generation.

The experiment verified metadata storage rather than complete waveform persistence. Browser-level alert delivery was not included in the latency measurements.

## 6. Distributed Ingestion Evaluation

### 6.1. Experimental Configuration

- Dataset: REAL-2026.
- Workload: RW3.
- Configured target rate: 300 messages per second.
- Messages per configuration: 18,000.
- Kafka partitions: 3 per input and output topic.
- Spark version: 3.5.5.
- Spark micro-batch trigger: 2 seconds.
- Spark executor memory: 512 MiB per executor.
- Spark executor cores: 1 per executor.

### 6.2. Performance Results

| Metric | Python | Spark 1 Worker | Spark 2 Workers |
|---|---:|---:|---:|
| Producer throughput (msg/s) | 299.6359 | 294.7573 | 218.9035 |
| Pipeline throughput (msg/s) | 186.9848 | 270.9037 | 205.9696 |
| Average latency (ms) | 17326.2043 | 4956.2064 | 10652.4516 |
| P95 latency (ms) | 35192.192 | 12340.454 | 21081.300 |
| Average CPU (%) | 17.6547 | 42.2754 | 34.5024 |
| Average RAM (MiB) | 6585.0074 | 6797.9148 | 6698.5985 |
| Speedup | 1.0000 | 1.4488 | 1.1015 |
| Received messages | 18,000 | 18,000 | 18,000 |
| Missing messages | 0 | 0 | 0 |
| Duplicate messages | 0 | 0 | 0 |
| Payload mismatches | 0 | 0 | 0 |

A total of 54,000 messages were successfully verified across the three configurations.

### 6.3. Performance Improvements

Compared with the Python baseline, Spark with one worker achieved:

- Throughput improvement: 44.8801%.
- Average latency reduction: 71.3947%.
- P95 latency reduction: 64.9341%.

Spark with two workers achieved a throughput improvement of 10.1531% compared with Python but performed worse than Spark with one worker.

The two-worker configuration did not maintain the configured producer rate. This suggests possible shared-resource contention, although the exact cause was not established through profiling.

## 7. Synthetic versus Real Waveform Evaluation

The synthetic DS-W3 and historical RW3 workloads were configured with the same target message rate and message count.

| Configuration | Synthetic throughput (msg/s) | Real throughput (msg/s) | Throughput reduction (%) |
|---|---:|---:|---:|
| Python | 297.5292 | 186.9848 | 37.1541 |
| Spark 1 Worker | 286.6888 | 270.9037 | 5.5060 |
| Spark 2 Workers | 288.9754 | 205.9696 | 28.7242 |

Spark with one worker exhibited the smallest observed throughput reduction between the synthetic and real waveform experiments.

However, the workloads differ in payload characteristics, station count, resource conditions, and percentile calculation methods. Therefore, the comparison is exploratory and does not establish a controlled causal relationship between waveform complexity and performance.

## 8. Research Contributions

The principal contributions of this project are:

1. An automated workflow for collecting and preprocessing historical seismic waveforms.
2. A reproducible historical replay mechanism supporting configurable workloads.
3. An asynchronous Kafka-based seismic processing architecture.
4. Integration of Spark Structured Streaming for distributed ingestion.
5. Comparative evaluation using synthetic and real seismic data.
6. Experimental verification of message integrity.
7. Identification of practical performance and scalability limitations.

## 9. Experimental Reproduction

### 9.1. Environment

The experimental environment uses:

- Windows host operating system.
- Docker Desktop and Docker Compose.
- Python virtual environment.
- Apache Kafka.
- Apache Spark 3.5.5.
- ObsPy 1.5.2.
- pandas, NumPy, Matplotlib, and psutil.

### 9.2. Configuration Files

```text
data_provider/config/workload.json
data_provider/config/distributed_workload.json
data_provider/config/real_data_config.json
kafka/compose.yaml
spark/compose.yaml
services/compose.yaml
services/compose.rd7.yaml
```

### 9.3. Main Processing Scripts

```text
data_provider/historical_waveform_preprocessor.py
data_provider/historical_replay_producer.py
spark/jobs/python_ingestion.py
spark/jobs/streaming_ingestion.py
experiments/real_data_measure.py
experiments/summarize_real_data.py
experiments/summarize_research.py
```

### 9.4. Infrastructure Startup

From the repository root using Windows Command Prompt:

```cmd
set COMPOSE_BAKE=false
docker compose -f kafka\compose.yaml up -d
```

For Spark infrastructure:

```cmd
docker compose -f spark\compose.yaml up -d --scale spark-worker=1
```

The two-worker configuration uses:

```cmd
docker compose -f spark\compose.yaml up -d --scale spark-worker=2
```

Spark Master UI:

```text
http://127.0.0.1:18080
```

The ingestion job must be started and ready before executing the corresponding benchmark. Each new benchmark requires empty input/output topics and an appropriate new consumer group or checkpoint.

### 9.5. Dataset Preparation

The locally collected historical waveform files, metadata, and collection receipts are required for preprocessing.

```cmd
python data_provider\historical_waveform_preprocessor.py
```

The generated dataset must match the preprocessing summary and dataset hash before historical replay.

### 9.6. Benchmark Execution

The benchmark script supports the PYTHON, SPARK1, and SPARK2 scenarios.

Example command for the Python scenario:

```cmd
python -u experiments\real_data_measure.py --scenario PYTHON --workload RW3 --duration 60 --input-topic seismic_ingestion_rd8_python --output-topic seismic_raw_rd8_python
```

Equivalent experiments use dedicated topics and the corresponding Spark ingestion configuration.

Existing benchmark topics must not be reused without appropriate isolation or reset. Detailed experimental configuration and results are recorded in the repository README files.

### 9.7. Regenerating Research Outputs

After the required experimental result files have been generated:

```cmd
python experiments\summarize_real_data.py
python experiments\summarize_research.py
```

The first script requires the RD8 performance results and corresponding local replay JSON files.

The second script requires the dataset preprocessing summary, RD7 verification results, RD8 summary, and synthetic distributed benchmark summary.

### 9.8. Result Directories

```text
experiments/distributed_results/
experiments/real_data_results/rd7/
experiments/real_data_results/rd8/
experiments/real_data_results/rd9/
```

The repository retains research summary tables, verification reports, scripts, and figures. Raw seismic data and large generated datasets remain outside Git.

## 10. Research Limitations

- Historical waveform collection covers only a subset of available seismic observations.
- Each formal distributed benchmark configuration was evaluated once.
- Spark workers share the same physical host.
- Actual producer throughput differs across configurations.
- Resource measurements represent total host utilization.
- Higher workloads were not formally evaluated using REAL-2026.
- Detection accuracy cannot be established without labelled ground truth.
- Historical replay does not represent live earthquake warning operation.
- Archive latency remains a significant performance limitation.
- Archive storage contains metadata rather than complete waveforms.
- Browser-level delivery was not validated in the final historical replay experiments.
- Observed message integrity does not establish an unconditional exactly-once delivery guarantee.

## 11. Future Work

- Simultaneous live seismic streaming from multiple stations.
- Physical multi-machine Spark deployment.
- Higher-load and repeated benchmark experiments.
- Detailed profiling of producer, Kafka, and Spark resource contention.
- Archive processing optimization and waveform persistence.
- Independently labelled seismic datasets.
- Deep learning-based P-wave detection.
- Comprehensive browser-level alert delivery and recovery testing.

## 12. Conclusion

This research demonstrates the feasibility of integrating real historical seismic waveforms into an asynchronous Kafka-based processing architecture with Python and Spark Structured Streaming.

The collected REAL-2026 dataset contains 15,092 waveform windows from 129 seismic stations associated with 34 earthquake events.

The backend pipeline and distributed ingestion experiments verified a combined total of 60,000 replayed messages without observed message loss.

Under the evaluated RW3 configuration, Spark with one worker achieved the best observed performance, improving throughput by 44.88% and reducing average latency by 71.39% compared with Python.

Increasing the number of Spark workers did not guarantee further performance improvements under the available hardware conditions.

The results provide an experimental foundation for future research on scalable seismic stream processing while identifying important limitations in resource availability, archival latency, detection validation, and distributed deployment.

## 13. Completion Status

The reduced historical seismic data research scope includes RD1, RD2, and RD4 through RD10.

RD3, simultaneous multi-station live streaming, is proposed for future work and is not claimed as completed.

The completion of the reduced scope does not imply production readiness or operational earthquake warning capability.