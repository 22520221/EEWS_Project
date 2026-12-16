\# Distributed Streaming – Experimental Results



\## 1. Mục tiêu thực nghiệm



Đánh giá khả năng ứng dụng Apache Spark Structured Streaming kết hợp Apache Kafka trong quá trình tiếp nhận, kiểm tra, chuẩn hóa và phân phối dữ liệu địa chấn trong hệ thống cảnh báo sớm động đất (EEWS).



Thực nghiệm tập trung vào khả năng xử lý dữ liệu từ nhiều trạm quan trắc mô phỏng, tính toàn vẹn dữ liệu, hiệu năng xử lý và khả năng mở rộng theo số lượng Spark Worker.



\## 2. Cấu hình thực nghiệm



Ba cấu hình được sử dụng:



\- DS-S1: Python Kafka Consumer/Producer, một tiến trình xử lý.

\- DS-S2: Spark Structured Streaming, một Worker, một Executor Core.

\- DS-S3: Spark Structured Streaming, hai Workers, hai Executor Cores.



Spark sử dụng phiên bản 3.5.5, Kafka Topic gồm ba partitions và chu kỳ micro-batch là 2 giây.



| Workload | Số trạm mô phỏng | Tốc độ phát tải (msg/s) | Thời gian (s) | Số bản ghi |

|---|---:|---:|---:|---:|

| DS-W1 | 100 | 20 | 60 | 1.200 |

| DS-W2 | 500 | 100 | 60 | 6.000 |

| DS-W3 | 1.000 | 300 | 60 | 18.000 |



\## 3. Kết quả thực nghiệm



\### 3.1. Tính toàn vẹn dữ liệu



Toàn bộ 9 thực nghiệm đều thành công với tổng cộng 75.600 bản ghi đầu ra. Không phát hiện bản ghi bị mất, trùng lặp hoặc nằm ngoài tập Event ID dự kiến.



Quá trình xác minh độc lập trên Kafka Input và Kafka Output đạt 18/18 kiểm tra thành công.



\### 3.2. Throughput



| Workload | Python | Spark 1 Worker | Spark 2 Workers |

|---|---:|---:|---:|

| DS-W1 | 19,85 | 18,96 | 18,99 |

| DS-W2 | 98,70 | 94,03 | 90,95 |

| DS-W3 | 297,53 | 286,69 | 288,98 |



Đơn vị: msg/s.



Cả ba cấu hình đều xử lý đầy đủ dữ liệu tại các mức tải được thiết lập. Python đạt throughput cao nhất trong cả ba workload.



\### 3.3. Độ trễ trung bình



| Workload | Python (ms) | Spark 1 Worker (ms) | Spark 2 Workers (ms) |

|---|---:|---:|---:|

| DS-W1 | 36,18 | 2.153,37 | 2.089,31 |

| DS-W2 | 39,47 | 1.675,76 | 1.533,56 |

| DS-W3 | 41,80 | 1.417,52 | 1.368,79 |



Spark có độ trễ cao hơn Python đáng kể. Nguyên nhân có thể đến từ cơ chế micro-batch, chi phí lập lịch tác vụ, phân vùng lại dữ liệu và giao tiếp giữa các thành phần xử lý.



Độ trễ này được đo từ thời điểm tạo bản ghi đến thời điểm nhận bản ghi tại Kafka Output của tầng ingestion, không phải độ trễ của toàn bộ hệ thống cảnh báo động đất.



\### 3.4. Hiệu quả mở rộng



So sánh Spark 2 Workers với Spark 1 Worker:



| Chỉ số | DS-W1 | DS-W2 | DS-W3 |

|---|---:|---:|---:|

| Throughput | +0,13% | -3,28% | +0,80% |

| Average Latency | -2,97% | -8,49% | -3,44% |

| P95 Latency | +20,09% | -14,50% | -2,41% |

| CPU trung bình | +20,71% | +5,03% | +5,65% |

| RAM trung bình | +1,94% | +0,24% | +0,78% |



Việc tăng số lượng Worker giúp giảm độ trễ trung bình ở cả ba workload. Tuy nhiên, throughput chưa cải thiện đáng kể và nhất quán, trong khi mức sử dụng tài nguyên toàn máy tăng.



Tại DS-W3, throughput tăng 0,80%, độ trễ trung bình giảm 3,44% và P95 Latency giảm 2,41%.



\## 4. Đóng góp của phương án đề xuất



\- Xây dựng tầng xử lý dữ liệu phân tán bằng Spark Structured Streaming và Kafka.

\- Hỗ trợ kiểm tra, chuẩn hóa và phân vùng dữ liệu theo mã trạm quan trắc.

\- Cho phép mở rộng số lượng Spark Worker thông qua Docker Compose.

\- Kiểm chứng khả năng xử lý dữ liệu từ tối đa 1.000 trạm mô phỏng tại mức tải phát 300 msg/s.

\- Xây dựng quy trình thực nghiệm, đo lường và xác minh tính toàn vẹn dữ liệu có thể tái sử dụng.

\- Kiểm chứng khả năng tích hợp tầng Distributed Streaming với P-wave Detector, Archiver và Decision Support System.



\## 5. Hạn chế



\- Các Spark Worker cùng hoạt động trên một máy vật lý có tài nguyên hạn chế.

\- Mỗi cấu hình và workload chỉ được thực nghiệm một lần.

\- CPU và RAM được đo trên toàn hệ thống, bao gồm các tiến trình nền.

\- Dữ liệu benchmark sử dụng amplitude mô phỏng, chưa đại diện đầy đủ cho dữ liệu waveform thực tế.

\- Throughput đo được phản ánh khả năng đáp ứng mức tải phát, chưa xác định năng lực xử lý tối đa.

\- Spark được bố trí sau Kafka Input nên chưa chứng minh khả năng loại bỏ nút thắt tại Data Provider nguồn.

\- Việc mở rộng Worker đồng thời tăng tổng số Core và Executor Memory, do đó chưa tách biệt ảnh hưởng của từng yếu tố.

\- Kết quả không chứng minh cơ chế exactly-once hoặc khả năng phục hồi trong mọi tình huống lỗi.



\## 6. Kết luận



Thực nghiệm xác nhận tính khả thi của việc tích hợp Spark Structured Streaming vào kiến trúc EEWS dựa trên Apache Kafka. Tầng xử lý phân tán có thể tiếp nhận, kiểm tra, chuẩn hóa và chuyển tiếp dữ liệu từ nhiều trạm mô phỏng mà không phát hiện mất hoặc trùng lặp bản ghi trong các trường hợp đã kiểm thử.



Tuy nhiên, trong môi trường một máy vật lý và mức tải tối đa 300 msg/s, Python vẫn đạt hiệu năng tốt hơn về throughput và độ trễ. Việc mở rộng từ một lên hai Spark Workers chỉ mang lại cải thiện nhẹ ở một số chỉ số.



Do đó, đóng góp chính của phương án là xây dựng và kiểm chứng kiến trúc có khả năng mở rộng phân tán, thay vì khẳng định Spark vượt trội Python về hiệu năng.



Các nghiên cứu tiếp theo cần thực nghiệm trên nhiều máy vật lý, tăng mức tải đến điểm bão hòa, sử dụng dữ liệu waveform thực tế, tối ưu chu kỳ micro-batch và thực hiện nhiều lần đo để đánh giá chính xác hơn hiệu quả mở rộng.



\## 7. Tệp kết quả



\- performance\_results.csv

\- benchmark\_validation.csv

\- distributed\_summary.csv

\- distributed\_scaling\_summary.csv

\- figures/01\_distributed\_throughput.png

\- figures/02\_distributed\_average\_latency.png

\- figures/03\_distributed\_p95\_latency.png

\- figures/04\_distributed\_cpu.png

\- figures/05\_distributed\_memory.png

