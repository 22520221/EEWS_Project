# EEWS Big Data – Earthquake Early Warning System



## 1. Giới thiệu



EEWS Big Data là dự án mô phỏng hệ thống cảnh báo sớm động đất, ứng dụng Apache Kafka, kiến trúc xử lý dữ liệu hướng sự kiện bất đồng bộ, Docker và Python Multiprocessing.



Dự án tập trung nghiên cứu khả năng xử lý dữ liệu địa chấn liên tục, mở rộng số lượng tiến trình xử lý, kiểm soát độ trễ và đảm bảo tính đầy đủ của dữ liệu trong quá trình vận hành.



## 2. Mục tiêu nghiên cứu



- Xây dựng kiến trúc Asynchronous Event-Driven Pipeline.

- Tách biệt các module xử lý thông qua Apache Kafka.

- Triển khai Multi-container Scaling cho P-Wave Detector và Archiver.

- Tích hợp Python Multiprocessing cho các tác vụ tính toán.

- Đánh giá hiệu năng thông qua Throughput, Latency, Consumer Lag, CPU và Memory.

- Kiểm soát Kafka Offset, khả năng phục hồi và tính đầy đủ của dữ liệu.

- So sánh hiệu quả giữa các cấu hình xử lý tuần tự và xử lý song song.



## 3. Công nghệ sử dụng



| Công nghệ | Vai trò |

|---|---|

| Python 3.13 | Phát triển các module và chương trình thực nghiệm |

| Apache Kafka 4.4.0 | Truyền tải dữ liệu hướng sự kiện |

| Docker | Container hóa các thành phần hệ thống |

| Docker Compose | Quản lý và triển khai Container |

| kafka-python | Kafka Producer và Consumer |

| NumPy | Xử lý tín hiệu địa chấn |

| Python Multiprocessing | Xử lý tính toán song song |

| Matplotlib | Trực quan hóa kết quả thực nghiệm |

| unittest | Kiểm thử chức năng và hồi quy |

| JSONL | Lưu trữ dữ liệu địa chấn |

| CSV | Lưu trữ kết quả thực nghiệm |

| Git và GitHub | Quản lý phiên bản mã nguồn |



## 4. Kiến trúc hệ thống



Hệ thống bao gồm bốn module độc lập:



### 4.1. Data Provider



- Sinh dữ liệu địa chấn mô phỏng.

- Hỗ trợ dữ liệu biên độ và dữ liệu dạng sóng.

- Điều chỉnh tốc độ gửi dữ liệu theo các Workload W1–W4.

- Gửi dữ liệu vào Kafka Topic seismic_raw.



### 4.2. P-Wave Detector



- Tiếp nhận dữ liệu từ seismic_raw.

- Phát hiện tín hiệu P-wave bằng phương pháp Amplitude Threshold hoặc Classic STA/LTA.

- Hỗ trợ xử lý theo Batch.

- Hỗ trợ chế độ Sequential và Multiprocessing.

- Gửi kết quả vào p_wave_results.

- Hỗ trợ mở rộng số lượng Container thông qua Kafka Consumer Group.



### 4.3. Archiver



- Tiếp nhận dữ liệu địa chấn từ seismic_raw.

- Kiểm tra và chuẩn hóa dữ liệu.

- Lưu trữ dữ liệu dưới định dạng JSONL.

- Gửi thông tin xác nhận lưu trữ vào archive_events.

- Hỗ trợ nhiều Container xử lý song song.



### 4.4. Decision Support System (DSS)



- Tiếp nhận kết quả từ p_wave_results.

- Áp dụng cơ chế ra quyết định dựa trên luật.

- Phân loại kết quả thành NORMAL, LOW, MEDIUM và HIGH.

- Gửi sự kiện cảnh báo vào alerts khi phát hiện tín hiệu P-wave.



## 5. Kafka Topics



| Topic | Partitions | Vai trò |

|---|---:|---|

| seismic_raw | 3 | Dữ liệu địa chấn đầu vào |

| p_wave_results | 3 | Kết quả phát hiện P-wave |

| archive_events | 1 | Xác nhận lưu trữ dữ liệu |

| alerts | 1 | Sự kiện cảnh báo |



P-Wave Detector và Archiver sử dụng Consumer Group độc lập để mỗi module có thể tiếp nhận đầy đủ dữ liệu đầu vào theo phạm vi đăng ký của mình.



## 6. Các kịch bản thực nghiệm



| Workload | Tốc độ gửi | Thời gian | Số Message |

|---|---|---:|---:|

| W1 | 20 msg/s | 60 giây | 1.200 |

| W2 | 100 msg/s | 60 giây | 6.000 |

| W3 | 300 msg/s | 60 giây | 18.000 |

| W4 | 20 → 300 → 20 msg/s | 90 giây | 10.200 |



Các chỉ số đánh giá:



- Throughput.

- Average Latency.

- P95 Latency.

- Message Loss Rate.

- Duplicate Message Rate.

- Consumer Lag.

- CPU Usage.

- Memory Usage.

- Speedup.



## 7. Các kết quả đã đạt được



### 7.1. Baseline Kafka



- Hoàn thành thực nghiệm các Workload W1–W4.

- Thu thập và tổng hợp kết quả Throughput, Latency và tài nguyên.

- Xây dựng các biểu đồ phục vụ phân tích hiệu năng.



### 7.2. Asynchronous Event-Driven Pipeline



- Xây dựng các module xử lý độc lập.

- Chuẩn hóa cấu trúc dữ liệu JSON.

- Tích hợp Kafka Producer và Consumer.

- Kiểm thử luồng xử lý giữa các module.



### 7.3. Multi-container Scaling



- Container hóa Detector, Archiver và DSS.

- Kiểm thử mở rộng Detector và Archiver với nhiều Container.

- Kiểm tra phân phối dữ liệu giữa các Consumer.

- Kiểm tra kết quả xử lý trong các kịch bản mở rộng và thu hẹp Container.



### 7.4. Python Multiprocessing



- Tích hợp ProcessPoolExecutor.

- Hỗ trợ cấu hình số lượng Worker.

- Kiểm thử xử lý theo Batch.

- So sánh Sequential, Multiprocessing 2 Worker và Multiprocessing 4 Worker.



Kết quả thực nghiệm ban đầu cho thấy Multiprocessing chưa cải thiện Throughput đối với khối lượng tính toán hiện tại do chi phí khởi tạo tiến trình, tuần tự hóa và truyền dữ liệu giữa các tiến trình.



Chế độ Sequential được giữ làm cấu hình mặc định trong giai đoạn hiện tại.



### 7.5. Kafka Offset và tính tương thích ngược



- Cấu hình linh hoạt Input Topic, Output Topic và Consumer Group.

- Hỗ trợ cấu hình Auto Offset Reset.

- Duy trì cơ chế Manual Offset Commit.

- Hoàn thành 38 Unit Test hồi quy.

- Hoàn thành 24 trường hợp kiểm tra cấu hình.

- Hoàn thành 14 nhóm kiểm tra tổng hợp tính tương thích ngược.

- Xác nhận Committed Offset của hệ thống chính không thay đổi trong quá trình chuẩn bị kiểm thử.



## 8. Cấu trúc thư mục



    EEWS_BigData/

    ├── data_provider/

    │   ├── config/

    │   ├── producer.py

    │   └── signal_generator.py

    ├── kafka/

    │   └── compose.yaml

    ├── services/

    │   ├── compose.yaml

    │   ├── p_wave_detector/

    │   ├── archiver/

    │   └── dss/

    ├── experiments/

    │   ├── results/

    │   ├── scaling_results/

    │   ├── offset_results/

    │   └── Experiment scripts

    ├── tests/

    ├── .gitignore

    ├── requirements.txt

    └── README.md



## 9. Cài đặt môi trường



Yêu cầu:



- Python 3.13.

- Docker Desktop.

- Docker Compose.

- Git.



Tạo môi trường Python trên Windows:



    python -m venv .venv

    .venv\Scripts\activate

    python -m pip install -r requirements.txt



## 10. Khởi chạy hệ thống



Khởi động Kafka:



    docker compose -f kafka/compose.yaml up -d



Kiểm tra Kafka:



    docker ps



Các Kafka Topic cần được tạo theo cấu hình tại mục 5 trước khi triển khai các module xử lý.



Khởi động các module:



    docker compose -f services/compose.yaml up -d --build



Kiểm tra trạng thái:



    docker compose -f services/compose.yaml ps



## 11. Thực nghiệm



Ví dụ chạy Workload W1 với dữ liệu biên độ:



    python data_provider/producer.py --workload W1 --mode amplitude



Ví dụ chạy Workload W1 với dữ liệu dạng sóng:



    python data_provider/producer.py --workload W1 --mode waveform



Kiểm thử cấu hình Consumer:



    python tests/test_consumer_configuration.py



Tổng hợp kết quả Multiprocessing đã lưu:



    python experiments/summarize_multiprocessing.py



Tổng hợp minh chứng tính tương thích ngược:



    python experiments/summarize_backward_compatibility.py



Các chương trình tổng hợp sử dụng kết quả thực nghiệm đã được lưu trước đó. Chúng không thay thế việc thực hiện lại toàn bộ thí nghiệm.



## 12. Tiến độ phát triển



| Nội dung | Trạng thái |

|---|---|

| Kafka Infrastructure | Hoàn thành |

| Baseline Experiments | Hoàn thành |

| Asynchronous Event-Driven Pipeline | Hoàn thành kiểm thử chức năng |

| Multi-container Scaling | Hoàn thành kiểm thử chức năng |

| Python Multiprocessing | Hoàn thành kiểm thử chức năng |

| Offset Management | Đang thực hiện |

| Backward Compatibility Testing | Hoàn thành |

| Isolated Offset Testing Environment | Đang phát triển |

| Fault Injection | Chưa hoàn thành |

| Failure Recovery Testing | Chưa hoàn thành |

| Parallel Processing Performance Evaluation | Chưa hoàn thành |



## 13. Giới hạn hiện tại



- Dữ liệu địa chấn được sinh bằng mô phỏng.

- Kafka sử dụng một Broker, chưa có khả năng dự phòng đa Broker.

- Chưa chứng minh cơ chế Exactly-once Delivery.

- Chưa hoàn thành kiểm thử mất dữ liệu và trùng lặp dữ liệu khi xảy ra sự cố.

- Chưa chứng minh Multiprocessing mang lại Speedup trong điều kiện thực nghiệm hiện tại.

- Chưa xác nhận mục tiêu độ trễ End-to-End trong mọi kịch bản tải.

- Các kết quả kiểm thử chức năng không đồng nghĩa với khả năng vận hành trong hệ thống cảnh báo động đất thực tế.



## 14. Quản lý mã nguồn



Dự án sử dụng Git và GitHub để quản lý phiên bản.



Sau mỗi Task hoàn thành:



1\. Kiểm thử chức năng.

2\. Lưu minh chứng.

3\. Kiểm tra thay đổi mã nguồn.

4\. Commit với nội dung mô tả rõ ràng.

5\. Push lên GitHub.



Các thư mục dữ liệu Kafka, môi trường Python, dữ liệu lưu trữ địa chấn phát sinh và thông tin xác thực không được đưa vào Repository.

## Separate Offset Testing Environment

A separate Docker Compose environment is provided for testing Kafka consumer offsets, message completeness, duplicate processing, and recovery scenarios without modifying the main pipeline configuration.

### Environment Configuration

| Component | Main environment | Offset testing environment |
|---|---|---|
| Compose project | eews-services | eews-offset-test |
| Compose file | services/compose.yaml | services/compose.offset-test.yaml |
| Detector image | eews-detector:2.0 | eews-detector:offset-test |
| Archiver image | eews-archiver:1.0 | eews-archiver:offset-test |
| DSS image | eews-dss:1.0 | eews-dss:offset-test |
| Storage | experiments/scaling_results/docker_storage | experiments/offset_results/storage |
| Auto offset reset | latest | earliest |
| Restart policy | unless-stopped | no |

### Test Kafka Topics

| Topic | Partitions |
|---|---:|
| offset_test_seismic_raw | 3 |
| offset_test_p_wave_results | 3 |
| offset_test_archive_events | 1 |
| offset_test_alerts | 1 |

### Test Consumer Groups

- offset_test_detector_group
- offset_test_archiver_group
- offset_test_dss_group

### Preparation and Build

Run the following commands from the project root on Windows CMD.

Create the test storage directory if it does not exist:

`if not exist experiments\offset_results\storage mkdir experiments\offset_results\storage`

Validate the test Compose configuration:

`docker compose -p eews-offset-test -f services/compose.offset-test.yaml config --quiet`

Build the test images:

`docker compose -p eews-offset-test -f services/compose.offset-test.yaml build`

The Kafka broker, external kafka_default network, and test topics must be prepared separately before starting the test services.

### Build Validation Results

The separate Docker Compose environment was successfully built and validated.

| Metric | Result |
|---|---|
| Automated validation checks | 14/14 PASS |
| Main image IDs unchanged | 3/3 |
| Test images created | 3/3 |
| Main containers unchanged | 4/4 |
| Existing consumer groups unchanged | 11/11 |
| Main partition offsets unchanged | 9/9 |
| Main consumer lag | 0 |
| Test partitions with zero log end offset | 8/8 |
| New test consumer groups at validation time | 0 |
| Persistent test containers at validation time | 0 |

### Validation Evidence

The automated summary script is located at:

`experiments/summarize_offset_test_build.py`

Run the script:

`python experiments/summarize_offset_test_build.py`

Generated reports:

- experiments/offset_results/offset_test_build_summary.csv
- experiments/offset_results/offset_test_build_summary.log

Supporting snapshots and validation logs are stored in:

- experiments/offset_results/snapshots/
- experiments/offset_results/logs/

### Current Limitations

- Validation is based on stored snapshots and offline image checks.
- The main and test environments share the same Kafka broker and Docker network.
- Resource-level isolation is not provided.
- Runtime test consumer group membership and storage isolation have not yet been verified.
- The earliest offset reset policy applies when no valid committed offset exists; it does not automatically reset existing committed offsets.
- Fault recovery, duplicate prevention, and exactly-once processing have not yet been established.

The next development stage is to start the test services and verify their runtime consumer groups, topic subscriptions, and storage configuration.

## Offset Testing Environment – Runtime Validation

### Objective

Validate the isolated offset testing environment at runtime before conducting message loss, duplication, offset recovery, and consumer failure experiments.

The testing environment uses dedicated Docker containers, Kafka topics, consumer groups, and storage directories while sharing the existing Kafka broker.

### Start the Testing Environment

Run the following commands from the project root after preparing the Kafka broker, test topics, Docker network, storage directory, and test images.

```cmd
docker compose -p eews-offset-test -f services\compose.offset-test.yaml up -d --no-build --pull never
```

Check container status:

```cmd
docker compose -p eews-offset-test -f services\compose.offset-test.yaml ps
```

### Runtime Validation Results

Validation date: December 13, 2026.

| Validation criterion | Result |
|---|---|
| Main container isolation | 4/4 PASS |
| Test container startup | 3/3 PASS |
| Test container restart count | 0 |
| Main image integrity | 3/3 PASS |
| Test image validation | 3/3 PASS |
| Runtime environment variables | 21/21 PASS |
| Separate writable storage mounts | PASS |
| Consumer group isolation | 3 new groups, none removed |
| Consumer group states | 6/6 Stable |
| Test partition assignments | 9/9 PASS |
| Main partition assignments | 9/9 PASS |
| Consumer-to-container mapping | 6/6 PASS |
| Initial test topic partitions | 8/8 empty |
| Initial test consumer offsets | 9/9 uncommitted |
| Main consumer offset integrity | 9/9 unchanged |
| Main consumer lag | 0 |
| Main storage SHA-256 integrity | 8/8 unchanged |
| Main Compose configuration | Unchanged |

Overall automated validation: **20/20 PASS**.

### Initial Consumer Offset State

All test topic partitions have earliest and latest offsets equal to zero.

The three test consumer groups have the following initial state:

| Field | Value |
|---|---|
| CURRENT-OFFSET | Not committed (-) |
| LOG-END-OFFSET | 0 |
| LAG | Undefined (-) |
| AUTO_OFFSET_RESET | earliest |

An undefined consumer lag is expected because the test groups have not committed any offsets.

The earliest offset reset policy applies when no valid committed offset is available. It does not automatically reset existing committed offsets.

### Resource Usage

The following values were collected using Docker resource snapshots while the system was idle.

| Metric | Before startup | After startup | Difference |
|---|---:|---:|---:|
| Running containers | 4 | 7 | +3 |
| CPU usage | 6.20% | 8.88% | +2.68 percentage points |
| Memory usage | 1285.12 MiB | 1383.91 MiB | +98.79 MiB |
| PIDS | 148 | 172 | +24 |

The three test containers consumed a combined 96.77 MiB of memory and 2.64% CPU at the final observation.

### Validation Script

Run the automated validation script:

```cmd
python experiments\summarize_offset_test_startup.py
```

The script validates recorded snapshots and startup logs without modifying Kafka topics, consumer offsets, Docker containers, or stored seismic data.

Generated reports:

- `experiments/offset_results/offset_test_startup_summary.csv`
- `experiments/offset_results/offset_test_startup_summary.log`

Supporting evidence:

- `experiments/offset_results/snapshots/`
- `experiments/offset_results/logs/`

Expected validation result:

```text
Total checks: 20
Passed: 20
Failed: 0
Overall result: PASS
```

### Limitations

- Validation is based on recorded runtime snapshots rather than continuous monitoring.
- The main and testing environments share the same Kafka broker and Docker resources.
- Resource measurements are idle snapshots, not workload benchmark averages.
- Six non-fatal serializer/deserializer deprecation warnings were observed.
- Main archive_events and alerts topic offsets were not compared.
- An immediate pre-start restart-count snapshot was not collected.
- Writable bind mount validation does not establish storage durability.
- Fault recovery, message completeness, duplicate prevention, and exactly-once processing have not yet been established.

The isolated testing environment is ready for subsequent controlled offset and failure experiments.

## Storage Validation Environment – Baseline Verification

### Objective

Reuse the isolated offset testing environment and verify its readiness before developing storage validation tools for message completeness, duplication detection, and failure recovery experiments.

### Storage Configuration

| Component | Configuration |
|---|---|
| Main storage | `experiments/scaling_results/docker_storage` |
| Test storage | `experiments/offset_results/storage` |
| Container storage directory | `/data/seismic` |
| Storage format | JSON Lines (JSONL) |
| File naming convention | `YYYY-MM-DD_WORKER_ID.jsonl` |
| Supported event types | Amplitude and waveform events |
| Test restart policy | `no` |

### Environment Restoration

On December 14, 2026, all three offset testing containers were found stopped with exit code 255. The exact cause was not established.

The existing containers were restarted without rebuilding images or recreating containers:

```cmd
docker compose -p eews-offset-test -f services/compose.offset-test.yaml start
```

### Validation Results

| Validation criterion | Result | Status |
|---|---|---|
| Test containers restored | 3/3 | PASS |
| Existing container IDs preserved | 7/7 | PASS |
| Kafka startup connections | 3/3 | PASS |
| Stable test consumer groups | 3/3 | PASS |
| Consumer group members | One per group | PASS |
| Group-partition assignments | 9/9 | PASS |
| Consumer-to-container mapping | 3/3 | PASS |
| Test topic latest offsets | 8/8 unchanged and zero | PASS |
| Test consumer committed offsets | 9/9 uncommitted | PASS |
| Test storage directory | Empty | PASS |
| Main storage SHA-256 comparison | 8/8 unchanged | PASS |
| Evidence files | 17/17 | PASS |

The main storage contained eight files with a total size of 2,996,965 bytes. SHA-256 snapshots collected before and after environment restoration were identical.

### Evidence

The verification produced 17 evidence files:

- Three pre-restoration snapshots.
- Eleven post-restoration snapshots.
- Three service startup logs.

Evidence directories:

- `experiments/offset_results/snapshots/`
- `experiments/offset_results/logs/`

Snapshot filenames use the `before_storage_validation_` and `after_storage_validation_` prefixes. Startup logs use the `storage_validation_` prefix.

### Storage Implementation Review

The existing Archiver supports single-event and batch-event JSONL storage. Separate worker filenames allow multiple Archiver instances to write to independent files.

The current implementation does not provide explicit event deduplication, fsync-based durability guarantees, or automatic recovery of partially written JSONL records.

These limitations will be investigated in subsequent offset and failure recovery experiments.

### Limitations

This verification establishes environment readiness and storage integrity at the observed checkpoints only.

No test messages were produced, no consumer offsets were reset, and no application source code was modified.

The restoration does not demonstrate message recovery, exactly-once processing, storage durability under failure, or performance improvement.

The main and testing environments continue to share the same Kafka broker and Docker network.

### Conclusion

The isolated storage environment is ready for the development and testing of storage validation tools.

## Experiment Evidence Structure and Run Initialization

The isolated offset testing environment uses a standardized
per-experiment evidence structure to support reproducible
data completeness and recovery experiments.

Each experiment is identified by a Scenario ID, Test ID,
and Run ID.

The evidence structure separates expected events, actual records,
runtime snapshots, execution logs, and validation reports.

### Experiment Documentation

| Component | Location |
|---|---|
| Evidence structure | experiments/offset_results/runs/README.md |
| Identifier conventions | experiments/offset_results/runs/IDENTIFIERS.md |
| Manifest specification | experiments/offset_results/runs/MANIFEST.md |
| Expected events specification | experiments/offset_results/runs/EXPECTED_EVENTS.md |
| Validation report specification | experiments/offset_results/runs/VALIDATION_REPORT.md |
| Experiment templates | experiments/offset_results/runs/templates/ |

### Initialization Utilities

| Utility | Purpose |
|---|---|
| experiments/init_offset_test_run.py | Initialize a new experiment directory |
| tests/test_init_offset_test_run.py | Verify initializer functionality |
| experiments/summarize_run_initialization.py | Summarize recorded initialization evidence |

Example initialization command:

```cmd
python experiments\init_offset_test_run.py --scenario NORMAL
```

Run the initializer unit tests:

```cmd
python -m unittest discover -s tests -p "test_init_offset_test_run.py" -v
```

### Verification Results

| Verification item | Result |
|---|---|
| Initializer unit tests | 16/16 PASS |
| Integration test groups | 10/10 PASS |
| Evidence summary checks | 10/10 PASS |
| Initialized experiment directories | 2 |
| Directories per experiment | 5 |
| Files per experiment | 4 |
| Expected events CSV columns | 16 |
| Validation summary CSV columns | 19 |
| Validation sources | 5 |
| Main storage files preserved | 8/8 |
| Previous run files preserved | 4/4 |
| SHA-256 snapshot comparisons | 3/3 PASS |
| Git ignore path checks | 7/7 PASS |

The recorded initialization verification used the following
experiment identities:

| Test ID | Run ID |
|---|---|
| INIT-CHECK-001 | 8AEC2EBB |
| INIT-CHECK-002 | D70F70BD |

The verification summary is available at:

`experiments/offset_results/run_initialization_summary.csv`

The unit test log is available at:

`experiments/offset_results/logs/run_initialization_unit_tests.log`

### Verification Scope

This implementation establishes the experiment evidence structure
and automated directory initialization.

No seismic messages were generated or sent to Kafka during
initialization verification.

The main storage and isolated test storage contents were unchanged
at the recorded snapshot comparison points.

No changes to the pipeline services or Kafka configuration were
required.

The initializer does not implement JSONL record validation,
message completeness measurement, deduplication, failure recovery,
or exactly-once processing guarantees.

The INIT-CHECK experiments remain in CREATED and NOT_RUN states
because no pipeline execution was performed.

## JSONL Storage Validation

### Objective

Provide an independent and read-only validation
utility for archived seismic JSONL records.

The utility supports storage verification without
modifying the existing Kafka processing pipeline.

### Implementation

The storage validator is implemented in:

`experiments/validate_offset_storage.py`

The validation specification is available at:

`experiments/offset_results/runs/JSONL_VALIDATION.md`

The implementation includes:

- Recursive JSONL file discovery.
- Streaming line-by-line reading.
- UTF-8 and JSON validation.
- Archive schema validation.
- Event identity validation.
- Numeric and waveform validation.
- Record classification and diagnostics.

### Usage

Discover JSONL files in the isolated test storage:

    python experiments/validate_offset_storage.py

Discover JSONL files in the historical storage:

    python experiments/validate_offset_storage.py --storage-dir experiments/scaling_results/docker_storage

The current command-line interface performs file
discovery. Record-level validation functions are
available through the Python module.

### Automated Testing

Run the storage validation unit tests:

    python -m unittest discover -s tests -p test_offset_storage_validation.py -v

Run the evidence summary unit tests:

    python -m unittest discover -s tests -p test_summarize_jsonl_validation.py -v

### Verification Results

| Verification | Result |
| --- | --- |
| Storage validation unit tests | 120/120 PASS |
| Evidence summary unit tests | 20/20 PASS |
| Run initialization regression tests | 16/16 PASS |
| Combined unit tests | 156/156 PASS |
| Evidence summary criteria | 12/12 PASS |
| Matching SHA-256 snapshots | 7/7 |
| Protected main storage files | 8/8 unchanged |
| Isolated test storage files | 0 |

### Evidence Summary

Generate the verification summary:

    python experiments/summarize_jsonl_validation.py

The generated CSV file is:

`experiments/offset_results/jsonl_validation_summary.csv`

### Current Limitations

The validator checks record structure, identity,
numeric fields, and waveform consistency.

Event completeness, duplicate detection, and
payload integrity comparison require additional
implementation.

The current evidence summary is tied to the
historical verification baseline.

These results do not establish exactly-once
processing, crash recovery, or storage durability.

## Multi-container Scaling Evaluation

### Experimental Configuration

The experiment evaluates horizontal scaling of the P-wave Detector and Archiver services using Apache Kafka consumer groups.

All scenarios use workload W3S with 6,000 waveform events, a target input rate of 300 messages per second, random seed 42, and sequential processing mode.

| Scenario | Detector Replicas | Archiver Replicas | DSS Replicas | Total Containers |
|---|---:|---:|---:|---:|
| S1 | 1 | 1 | 1 | 4 |
| S2 | 2 | 2 | 1 | 6 |
| S3 | 3 | 3 | 1 | 8 |

### Performance Results

| Metric | S1 | S2 | S3 |
|---|---:|---:|---:|
| Run ID | 11432458 | 9E49594D | 7FC1F0B8 |
| Expected Messages | 6000 | 6000 | 6000 |
| Successful Messages | 6000 | 5994 | 6000 |
| Producer Throughput (msg/s) | 57.45 | 48.30 | 50.87 |
| Detector Throughput (msg/s) | 57.56 | 50.57 | 50.97 |
| Archiver Throughput (msg/s) | 57.42 | 49.79 | 50.92 |
| Detector Average Latency (ms) | 42416.42 | 53526.74 | 49071.09 |
| Archiver Average Latency (ms) | 42428.47 | 55750.77 | 49097.19 |
| Detector P95 Latency (ms) | 79533.39 | 96701.53 | 93508.73 |
| Archiver P95 Latency (ms) | 79536.93 | 96746.87 | 93508.73 |
| Missing Rate (%) | 0.0 | 0.1 | 0.0 |
| Duplicate Records per Output Topic | 0 | 0 | 0 |
| Final Consumer Lag | 0 | 0 | 0 |

### Resource Utilization

Resource measurements include the Kafka broker and application containers during the producer execution interval.

| Metric | S1 | S2 | S3 |
|---|---:|---:|---:|
| Valid Samples | 52 | 53 | 56 |
| Average CPU (%) | 125.91 | 251.67 | 169.25 |
| Maximum Observed CPU (%) | 184.09 | 1172.18 | 390.92 |
| Average Memory (MiB) | 1303.13 | 1395.15 | 1478.90 |
| Maximum Observed Memory (MiB) | 1304.00 | 1408.00 | 1484.25 |

CPU utilization represents the sum of container CPU percentages across multiple logical processors.

### Discussion

The experiments demonstrate successful horizontal scaling and partition distribution across multiple Detector and Archiver replicas. All consumer groups reached zero lag after processing.

However, increasing the number of replicas did not improve observed throughput or latency under the tested conditions. S1 achieved the highest throughput and lowest average latency while consuming fewer resources.

S2 encountered six producer failures caused by NotLeaderForPartitionError. Both measured output topics received 5,994 unique events, matching the number of successfully acknowledged input messages. The measurement was manually interrupted after the producer completed.

The results suggest that producer throughput, shared Kafka infrastructure, resource contention, and communication overhead may limit the benefits of horizontal scaling.

### Limitations

- Each configuration was evaluated using one official run.
- The actual producer throughput was significantly below the target rate of 300 messages per second.
- S2 encountered producer errors, limiting direct performance comparability.
- Measured latency represents the interval between the source event timestamp and observation of the output message, rather than isolated processing time or final DSS alert latency.
- Resource measurements exclude the producer running on the Windows host and processing outside the producer execution interval.
- Detector and Archiver replicas were scaled simultaneously, preventing isolation of individual scaling effects.
- Output completeness was evaluated using event identities, not full storage payload validation.
- The experiment does not establish maximum processing capacity or statistically significant performance improvements.

### Conclusion

Multi-container scaling was successfully implemented and functionally validated. Nevertheless, performance improvements were not demonstrated under the current experimental conditions. Further optimization of the producer and shared Kafka infrastructure would be necessary to evaluate scaling under sustained high input rates.

### Result Files

- experiments/scaling_results/scaling_performance.csv
- experiments/scaling_results/scaling_resource_summary.csv
- experiments/scaling_results/workload_timing.csv
- experiments/results/resource_monitor_20261215_173050.csv
- experiments/results/resource_monitor_20261215_175941.csv
- experiments/results/resource_monitor_20261215_181126.csv

## Multiprocessing Performance Evaluation

### Experimental Configuration

The P-wave Detector supports sequential processing and multiprocessing with configurable worker counts.

The evaluation reuses the existing benchmark and pipeline experiments conducted during the implementation phase.

The benchmark uses 1,000 waveform events per repetition, three repetitions per configuration, and a batch size of 32.

### Algorithm Benchmark Results

| Metric | Sequential | 2 Workers | 4 Workers |
|---|---:|---:|---:|
| Startup and Warmup (ms) | 2.094 | 579.187 | 309.587 |
| Mean Duration (ms) | 68.129 | 266.106 | 225.826 |
| Standard Deviation (ms) | 18.892 | 63.085 | 19.709 |
| Throughput (msg/s) | 14678.11 | 3757.90 | 4428.18 |
| Speedup | 1.000 | 0.256 | 0.3017 |
| Throughput Change (%) | 0.00 | -74.40 | -69.83 |
| Identical Result Runs | 3/3 | 3/3 | 3/3 |
| Validation Status | PASS | PASS | PASS |

Sequential processing achieved the highest benchmark throughput. Multiprocessing with four workers performed better than multiprocessing with two workers, but neither configuration exceeded the sequential baseline.

### Pipeline Evaluation

Each pipeline configuration processes 30 input events, including 15 positive P-wave signals and 15 negative signals.

| Metric | Sequential | 2 Workers | 4 Workers |
|---|---:|---:|---:|
| Run ID | MPSEQ01 | MPWORKER02 | MPWORKER04 |
| Input Records | 30 | 30 | 30 |
| Detector Results | 30 | 30 | 30 |
| Archived Records | 30 | 30 | 30 |
| Archive Confirmations | 30 | 30 | 30 |
| Alert Records | 15 | 15 | 15 |
| First Batch Duration (ms) | 104.158 | 1642.622 | 1300.494 |
| Remaining Batch Duration (ms) | 108.833 | 41.525 | 81.926 |
| Total Batch Duration (ms) | 212.991 | 1684.147 | 1382.420 |
| First Batch Time Share (%) | 48.90 | 97.53 | 94.07 |
| Missing Records | 0 | 0 | 0 |
| Duplicate Records | 0 | 0 | 0 |
| Unexpected Records | 0 | 0 | 0 |
| Invalid Records | 0 | 0 | 0 |
| Validation Status | PASS | PASS | PASS |

All 12 topic validation cases passed, covering 315 Kafka records across the three configurations.

The first batch accounted for more than 94% of the total measured batch processing time in both multiprocessing configurations. This observation is consistent with substantial initialization overhead.

After the first batch, processing the remaining 29 events required less time in both multiprocessing configurations than in sequential mode. However, differences in batch distribution and the small workload prevent a definitive conclusion about sustained processing performance.

### Resource Utilization

| Metric | 2 Workers | 4 Workers |
|---|---:|---:|
| Memory Before Processing (MiB) | 51.23 | 43.62 |
| Memory After Processing (MiB) | 110.10 | 157.50 |
| Memory Increase (MiB) | 58.87 | 113.88 |
| PIDs Before Processing | 19 | 19 |
| PIDs After Processing | 53 | 85 |

Multiprocessing increased memory consumption and the number of operating system tasks.

The resource measurements are snapshots rather than continuous measurements. They do not represent average or peak resource utilization during processing.

### Discussion and Limitations

- Multiprocessing was successfully implemented and integrated into the asynchronous Kafka pipeline.
- All evaluated configurations preserved the expected detection results and passed the available pipeline validation checks.
- Process initialization, inter-process communication, serialization, and synchronization may outweigh parallel processing benefits for small workloads.
- The pipeline experiment uses only 30 input events per configuration.
- Batch processing durations do not represent end-to-end alert latency.
- Resource snapshots cannot establish average CPU utilization or peak memory consumption.
- The experiments do not establish multiprocessing performance under larger sustained workloads.

### Conclusion

Multiprocessing is functionally correct under the tested conditions but does not improve overall performance compared with sequential processing.

Sequential processing remains the default configuration because it provides the highest observed benchmark throughput and lowest total batch processing duration.

Multiprocessing remains available as an optional processing mode for future experiments involving larger workloads and more computationally intensive signal processing.

### Result Files

- experiments/scaling_results/multiprocessing_benchmark_summary.csv
- experiments/scaling_results/multiprocessing_pipeline_summary.csv
- experiments/scaling_results/multiprocessing_pipeline_validation.csv
- experiments/scaling_results/multiprocessing_resource_summary.csv

## Final Research Evaluation

### Solution 1: Asynchronous Event-Driven Pipeline

The proposed architecture successfully decouples the Data Provider, P-wave Detector, Archiver, and Decision Support System through Apache Kafka topics.

The implemented pipeline supports waveform ingestion, STA/LTA-based P-wave detection, persistent JSONL storage, and simulated earthquake alerts.

Manual offset commits, fault injection, storage deduplication, and consumer group rebalancing were implemented and evaluated.

| Scenario | Input Events | Stored Records | Duplicate Records | Missing Events |
|---|---:|---:|---:|---:|
| Normal Operation | 30 | 30 | 0 | 0 |
| Failure Before Commit | 30 | 31 | 1 | 0 |
| Failure After Commit | 30 | 30 | 0 | 0 |
| Failure Before Commit with Deduplication | 30 | 30 | 0 | 0 |
| Restart and Rebalance | 30 | 30 | 0 | 0 |

The results demonstrate successful recovery under the evaluated failure scenarios. Storage deduplication eliminates duplicate stored records in the tested replay scenario, but does not guarantee exactly-once processing across the entire pipeline.

### Solution 2: Multi-container Scaling and Multiprocessing

Horizontal scaling and configurable multiprocessing were successfully implemented.

Kafka consumer groups distributed partitions across multiple Detector and Archiver replicas. All evaluated scaling configurations eventually reached zero consumer lag.

However, increasing the number of replicas did not improve observed throughput or latency under the tested conditions.

Multiprocessing also preserved the expected detection results but introduced additional processing overhead and memory consumption.

| Research Objective | Evaluation |
|---|---|
| Asynchronous Module Communication | Achieved |
| Independent Service Deployment | Achieved |
| Fault Recovery | Achieved in Tested Scenarios |
| Storage Deduplication | Achieved in Tested Scenario |
| Multi-container Scaling | Achieved |
| Multiprocessing Integration | Achieved |
| Improved Throughput | Not Demonstrated |
| Reduced Latency | Not Demonstrated |
| Reduced Resource Consumption | Not Demonstrated |
| Alert Latency Target of 2–3 Seconds | Not Established |

### Recommended Configuration

Based on the available experimental results, the recommended configuration is:

- One Kafka broker.
- One P-wave Detector replica.
- One Archiver replica.
- One DSS replica.
- Sequential processing mode.
- Three partitions for seismic_raw and p_wave_results.
- Manual offset commits.
- Configurable multiprocessing and storage deduplication.

The recommended configuration reflects the tested environment rather than a universally optimal architecture.

### Research Limitations

- Experiments use synthetic seismic waveform data rather than real-world seismic station streams.
- The Kafka deployment uses a single broker and does not establish broker-level fault tolerance.
- Each official scaling configuration was evaluated using one run.
- Actual producer throughput was significantly below the configured target input rate.
- Scenario S2 encountered six producer failures.
- Scaling experiments do not isolate the individual effects of Detector and Archiver replication.
- Multiprocessing experiments use limited workload sizes and resource snapshots.
- The measured output latency does not represent final end-to-end alert latency.
- Exactly-once processing across Kafka topics and persistent storage is not guaranteed.
- The current storage deduplication implementation requires further evaluation under concurrent workloads.

### Experimental Figures

#### Multi-container Scaling Throughput

![Scaling Throughput](experiments/scaling_results/figures/01_scaling_throughput.png)

#### Multi-container Scaling Latency

![Scaling Latency](experiments/scaling_results/figures/02_scaling_latency.png)

#### Multi-container Scaling CPU Usage

![Scaling CPU](experiments/scaling_results/figures/03_scaling_cpu.png)

#### Multi-container Scaling Memory Usage

![Scaling Memory](experiments/scaling_results/figures/04_scaling_memory.png)

#### Multiprocessing Throughput

![Multiprocessing Throughput](experiments/scaling_results/figures/05_multiprocessing_throughput.png)

#### Multiprocessing Batch Duration

![Multiprocessing Batch Duration](experiments/scaling_results/figures/06_multiprocessing_batch_duration.png)

### Reproduce Experimental Figures

Run the following command from the project root:

`python experiments/plot_final_results.py`

The generated figures are stored in:

`experiments/scaling_results/figures/`

### Final Conclusion

This project successfully implements an asynchronous earthquake early warning research pipeline using Apache Kafka, containerized services, configurable parallel processing, and persistent waveform storage.

The experimental results demonstrate functional correctness, modularity, and recovery capabilities under the evaluated scenarios.

Although horizontal scaling and multiprocessing were successfully integrated, the expected performance improvements were not demonstrated in the current experimental environment.

The findings highlight the importance of workload characteristics, producer capacity, process initialization overhead, communication costs, and resource availability when designing distributed real-time processing systems.

Future work should focus on improving producer capacity, evaluating sustained high-load workloads, reducing multiprocessing overhead, optimizing storage deduplication, and validating end-to-end alert latency using real seismic data.

## RD8 - Distributed Ingestion Benchmark with REAL-2026

### Experimental Configuration

- Dataset: REAL-2026 historical seismic waveforms.
- Data providers: EarthScope and GEOFON.
- Dataset size: 15,092 waveform windows.
- Earthquake events: 34.
- Seismic stations: 129.
- Workload: RW3.
- Target rate: 300 messages/second.
- Target duration: 60 seconds.
- Messages per experiment: 18,000.
- Random seed: 42.
- Kafka partitions: 3 per input/output topic.
- Spark version: 3.5.5.
- Spark micro-batch trigger: 2 seconds.
- Configurations: Python, Spark 1 Worker, Spark 2 Workers.

### Experimental Results

| Metric | Python | Spark 1 Worker | Spark 2 Workers |
|---|---:|---:|---:|
| Producer throughput (msg/s) | 299.64 | 294.76 | 218.90 |
| Pipeline throughput (msg/s) | 186.98 | 270.90 | 205.97 |
| Average latency (ms) | 17326.20 | 4956.21 | 10652.45 |
| P95 latency (ms) | 35192.19 | 12340.45 | 21081.30 |
| Average host CPU (%) | 17.65 | 42.28 | 34.50 |
| Average host RAM (MiB) | 6585.01 | 6797.91 | 6698.60 |
| Throughput speedup | 1.0000 | 1.4488 | 1.1015 |
| Received messages | 18000 | 18000 | 18000 |
| Missing messages | 0 | 0 | 0 |
| Duplicate messages | 0 | 0 | 0 |
| Payload mismatches | 0 | 0 | 0 |
| Message loss (%) | 0 | 0 | 0 |
| Validation status | PASS | PASS | PASS |

### Key Findings

- All three configurations successfully processed 54,000 messages in total without missing, duplicate, unexpected, or mismatched validated payloads.
- Spark with one worker achieved the highest observed pipeline throughput.
- Compared with Python, Spark with one worker improved throughput by 44.88%, reduced average latency by 71.39%, and reduced P95 latency by 64.93%.
- Spark with two workers improved throughput by 10.15% compared with Python but performed worse than the single-worker configuration.
- Increasing the number of workers did not guarantee better performance under the available hardware constraints.
- The reduced producer throughput in the two-worker configuration suggests possible resource contention, although the exact bottleneck was not established through profiling.

### Experimental Limitations

- Each configuration was evaluated once using RW3. Results are exploratory rather than statistically conclusive.
- Spark workers were deployed in separate containers on the same physical machine.
- CPU and memory measurements represent host-level resource usage.
- Each experiment reused 2,908 source windows to generate 18,000 messages from the original 15,092 windows.
- Replayed windows do not represent additional independent seismic observations.
- The actual producer throughput differed between configurations, particularly for Spark with two workers.
- Measured latency represents historical replay-to-ingestion-output delivery, not earthquake detection or official warning latency.
- Validation covers message identifiers and selected waveform and metadata fields, not an unconditional exactly-once delivery guarantee.
- Higher workloads and multi-machine deployment remain future work.

### Output Files

- `experiments/real_data_results/rd8/performance_results.csv`
- `experiments/real_data_results/rd8/real_data_summary.csv`
- `experiments/real_data_results/rd8/figures/`

### Reproduction Scripts

- `data_provider/historical_replay_producer.py`
- `spark/jobs/python_ingestion.py`
- `spark/jobs/streaming_ingestion.py`
- `experiments/real_data_measure.py`
- `experiments/summarize_real_data.py`

Reproduction requires the locally prepared REAL-2026 dataset and corresponding historical replay result files. Raw seismic data and large generated datasets are excluded from Git.

**RD8 validation status: PASS.**

## RD9 - Research Results and Comparative Analysis

### Dataset Characteristics

The REAL-2026 dataset was constructed using historical seismic waveforms collected from EarthScope and GEOFON.

| Metric | Value |
|---|---:|
| Collected waveforms | 266 |
| Valid waveforms | 266 |
| Earthquake events | 34 |
| Unique seismic stations | 129 |
| Original samples | 5646000 |
| Candidate windows | 15960 |
| Removed overlapping windows | 868 |
| Final waveform windows | 15092 |
| Final samples | 5287500 |
| Window duration | 10 seconds |
| Cumulative waveform duration | 41.9222 hours |
| Processed dataset size | 45.7755 MiB |

### End-to-End Pipeline Evaluation

The RW2 experiment successfully processed 6,000 historical replay messages through the backend pipeline.

- Message loss: 0%.
- Duplicate messages: 0.
- Detection triggers: 1,547.
- Detection trigger rate: 25.7833%.
- Average producer-to-alert latency: 2.3907 seconds.
- Average producer-to-archive latency: 137.5505 seconds.
- All verified alerts were classified as UNVERIFIED rather than official earthquake warnings.

The detection trigger rate does not represent detection accuracy. Archive storage contains metadata records rather than complete waveforms.

### Synthetic versus Real Waveform Comparison

Both benchmark groups used a configured target rate of 300 messages per second and 18,000 messages per configuration.

| Configuration | Synthetic throughput (msg/s) | Real throughput (msg/s) | Throughput reduction (%) |
|---|---:|---:|---:|
| Python | 297.5292 | 186.9848 | 37.1541 |
| Spark 1 Worker | 286.6888 | 270.9037 | 5.5060 |
| Spark 2 Workers | 288.9754 | 205.9696 | 28.7242 |

Spark with one worker achieved the best observed performance on real waveform data, improving throughput by 44.8801% and reducing average latency by 71.3947% compared with the Python baseline.

### Research Contributions

- Integration of real historical seismic waveforms into a Kafka-based event-driven processing pipeline.
- Automated seismic data collection, preprocessing, deduplication, and workload replay.
- Comparative evaluation of Python ingestion and Spark Structured Streaming.
- Identification of performance benefits and scaling limitations under constrained hardware resources.
- Verification of message integrity across the tested backend pipeline and distributed ingestion configurations.

### Research Limitations

- The collected dataset represents a subset of available seismic observations in 2026.
- Each distributed benchmark configuration was evaluated once.
- Synthetic and real workloads differ in payload characteristics, station count, and P95 calculation methods.
- Actual producer throughput differed across configurations.
- Spark workers shared the same physical machine.
- Resource contention is suspected but has not been established through profiling.
- Detection accuracy cannot be established without independently labelled ground truth.
- Historical replay latency does not represent live earthquake warning latency.
- Archive latency remains a significant performance limitation.
- Browser-level alert delivery and multi-machine scaling were not validated in these experiments.

### Research Outputs

Generated by `experiments/summarize_research.py`.

Output directory: `experiments/real_data_results/rd9/`

- Seven CSV summary tables.
- One JSON research summary.
- Seven publication-oriented figures at 300 DPI.

Reproduction requires the REAL-2026 preprocessing summary and the previously generated RD7, RD8, and distributed benchmark results.

**RD9 validation status: PASS.**

## RD10 - Final Research Documentation

The REAL-2026 historical seismic data research has been completed within the reduced experimental scope.

### Final Research Report

[REAL-2026 Research Report](docs/REAL_2026_RESEARCH_REPORT.md)

The report consolidates the system architecture, dataset preparation, experimental methodology, performance results, reproduction guidance, research contributions, limitations, and future work.

### Final Achievements

- 266 valid historical seismic waveforms.
- 34 earthquake events and 129 seismic stations.
- 15,092 preprocessed waveform windows.
- 5,287,500 seismic samples.
- 41.9222 cumulative hours of seismic signals.
- 60,000 verified replay messages across RD7 and RD8.
- Zero observed message loss in the evaluated experiments.
- Spark 1 Worker throughput improvement: 44.8801%.
- Spark 1 Worker average latency reduction: 71.3947%.
- Spark 1 Worker P95 latency reduction: 64.9341%.

### Final Validation

- Main Python scripts passed syntax compilation.
- Experimental result files are tracked in Git.
- Research documentation has been created.
- Raw waveform datasets, Kafka data, and environment files are excluded from the tracked files checked during final validation.

### Scope Completion

RD1, RD2, and RD4 through RD10 constitute the reduced historical seismic data research scope.

RD3, simultaneous multi-station live seismic streaming, is deferred to future work and is not claimed as completed.

The completed system is a research prototype for seismic stream processing and performance evaluation, not a production-ready earthquake early warning system.

**Reduced REAL-2026 research scope: COMPLETE.**
