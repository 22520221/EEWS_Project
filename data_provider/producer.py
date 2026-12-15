import argparse
import json
import csv
import random
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer

if __package__:
    from .signal_generator import generate_waveform
else:
    from signal_generator import generate_waveform


# ==========================================
# 1. CẤU HÌNH
# ==========================================

BASE_DIR = Path(__file__).resolve().parent
CONFIG_FILE = BASE_DIR / "config" / "workload.json"

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "seismic_raw"


# ==========================================
# GHI NHAN THOI GIAN THUC NGHIEM
# ==========================================

RESULTS_DIR = BASE_DIR.parent / "experiments" / "results"
RESULTS_DIR.mkdir(parents=True, exist_ok=True)

TIMING_FILE = RESULTS_DIR / "workload_timing.csv"

SCALING_RESULTS_DIR = (
    BASE_DIR.parent
    / "experiments"
    / "scaling_results"
)

SCALING_TIMING_FILE = (
    SCALING_RESULTS_DIR
    / "workload_timing.csv"
)

def save_workload_timing(
    run_id,
    workload_name,
    start_time,
    end_time,
    duration,
    expected_messages,
    success_messages,
    failed_messages,
    mode="amplitude"
):
    fieldnames = [
        "run_id",
        "workload",
        "start_time",
        "end_time",
        "duration_seconds",
        "expected_messages",
        "success_messages",
        "failed_messages"
    ]

    timing_file = (
        SCALING_TIMING_FILE
        if mode == "waveform"
        else TIMING_FILE
    )

    timing_file.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    file_exists = timing_file.exists()

    with open(
        timing_file,
        "a",
        newline="",
        encoding="utf-8-sig"
    ) as file:

        writer = csv.DictWriter(file, fieldnames=fieldnames)

        if not file_exists or timing_file.stat().st_size == 0:
            writer.writeheader()

        writer.writerow({
            "run_id": run_id,
            "workload": workload_name,
            "start_time": start_time,
            "end_time": end_time,
            "duration_seconds": round(duration, 3),
            "expected_messages": expected_messages,
            "success_messages": success_messages,
            "failed_messages": failed_messages
        })

    print(f"Da luu thoi gian workload: {timing_file}")


# Danh sách các trạm địa chấn mô phỏng
STATIONS = [
    {"station_id": "STA001", "latitude": 10.772, "longitude": 106.698},
    {"station_id": "STA002", "latitude": 10.780, "longitude": 106.690},
    {"station_id": "STA003", "latitude": 10.765, "longitude": 106.710},
    {"station_id": "STA004", "latitude": 10.790, "longitude": 106.720},
    {"station_id": "STA005", "latitude": 10.750, "longitude": 106.680},
]


# ==========================================
# 2. ĐỌC FILE WORKLOAD.JSON
# ==========================================

def load_workloads():
    with open(CONFIG_FILE, "r", encoding="utf-8") as file:
        config = json.load(file)

    return config["workloads"]


# ==========================================
# 3. TẠO DỮ LIỆU ĐỊA CHẤN MÔ PHỎNG
# ==========================================



def generate_seismic_data(
    sequence,
    run_id,
    mode="amplitude",
    seed=42
):
    if mode not in ("amplitude", "waveform"):
        raise ValueError("Mode khong hop le")

    if mode == "waveform":
        # Chon tram co the tai lap
        rng = random.Random(seed + sequence)
        station = rng.choice(STATIONS)
    else:
        station = random.choice(STATIONS)

    message = {
        "schema_version": "1.0",
        "event_type": "seismic.raw",

        "event_id": f"{run_id}-{sequence:06d}",
        "run_id": run_id,
        "sequence": sequence,

        "timestamp": datetime.now(
            timezone.utc
        ).isoformat(
            timespec="milliseconds"
        ).replace("+00:00", "Z"),

        "station_id": station["station_id"],
        "latitude": station["latitude"],
        "longitude": station["longitude"],

        "sampling_rate": 100,
        "channel": "HHZ",

        "data_source": "simulation"
    }

    if mode == "waveform":

        signal_type = (
            "noise"
            if sequence % 2 == 0
            else "p_wave"
        )

        signal = generate_waveform(
            signal_type=signal_type,
            sampling_rate=100,
            window_seconds=10,
            peak_amplitude=0.8,
            seed=seed + sequence
        )

        message.update(signal)

    else:

        message["amplitude"] = round(
            random.uniform(0.01, 1.0),
            4
        )

    return message




# ==========================================
# 4. GỬI MESSAGE THEO TỐC ĐỘ QUY ĐỊNH
# ==========================================

def send_messages(
    producer,
    duration,
    message_rate,
    run_id,
    sequence,
    mode="amplitude",
    seed=42
):
    total_messages = duration * message_rate
    futures = []

    print(f"\nBat dau gui: {message_rate} msg/s")
    print(f"Thoi gian: {duration} giay")
    print(f"So message du kien: {total_messages}")

    start_time = time.perf_counter()

    for i in range(total_messages):
        # Thời điểm dự kiến gửi message thứ i
        target_time = start_time + i / message_rate

        # Chờ đến thời điểm gửi
        remaining = target_time - time.perf_counter()

        if remaining > 0:
            time.sleep(remaining)

        message = generate_seismic_data(
            sequence + i,
            run_id,
            mode=mode,
            seed=seed
        )

        future = producer.send(TOPIC_NAME, value=message)
        futures.append(future)

    producer.flush()

    success_count = 0
    failed_count = 0

    for future in futures:
        try:
            future.get(timeout=10)
            success_count += 1
        except Exception as error:
            failed_count += 1
            print("Loi gui message:", error)

    elapsed = time.perf_counter() - start_time

    print("\n--- KET QUA GIAI DOAN ---")
    print(f"Message thanh cong: {success_count}")
    print(f"Message that bai: {failed_count}")
    print(f"Thoi gian: {elapsed:.2f} giay")
    print(f"Throughput thuc te: {success_count / elapsed:.2f} msg/s")

    return success_count, failed_count, sequence + total_messages


# ==========================================
# 5. CHẠY WORKLOAD
# ==========================================


def run_workload(
    producer,
    workload_name,
    workload,
    mode="amplitude",
    seed=42
):
    run_id = uuid.uuid4().hex[:8].upper()
    sequence = 1

    print("\n====================================")
    print(f"WORKLOAD: {workload_name}")
    print(f"Ten kich ban: {workload['name']}")
    print(f"Run ID: {run_id}")
    print(f"Data mode: {mode}")
    print(f"Seed: {seed}")
    print("====================================")

    total_success = 0
    total_failed = 0

    experiment_start = time.perf_counter()

    if "stages" in workload:

        for index, stage in enumerate(
            workload["stages"], start=1
        ):
            print(f"\nGIAI DOAN {index}")

            success, failed, sequence = send_messages(
                producer,
                stage["duration_seconds"],
                stage["message_rate"],
                run_id,
                sequence,
                mode=mode,
                seed=seed
            )

            total_success += success
            total_failed += failed

    else:

        total_success, total_failed, sequence = send_messages(
            producer,
            workload["duration_seconds"],
            workload["message_rate"],
            run_id,
            sequence,
            mode=mode,
            seed=seed
        )

    experiment_elapsed = (
        time.perf_counter() - experiment_start
    )

    print("\n====================================")
    print("TONG KET WORKLOAD")
    print("====================================")
    print(f"Run ID: {run_id}")
    print(f"Workload: {workload_name}")
    print(f"Du kien: {workload['total_messages']}")
    print(f"Thanh cong: {total_success}")
    print(f"That bai: {total_failed}")
    print(f"Thoi gian tong: {experiment_elapsed:.2f} giay")

    if experiment_elapsed > 0:
        print(
            "Throughput tong: "
            f"{total_success / experiment_elapsed:.2f} msg/s"
        )

    return run_id, total_success, total_failed, experiment_elapsed

# ==========================================
# 6. CHƯƠNG TRÌNH CHÍNH
# ==========================================

def main():
    parser = argparse.ArgumentParser(
        description="EEWS Seismic Data Provider"
    )

    parser.add_argument(
        "--workload",
        choices=["W1", "W2", "W3", "W4", "W3S"],
        required=True,
        help="Chon kich ban workload"
    )

    parser.add_argument(
        "--mode",
        choices=["amplitude", "waveform"],
        default="amplitude",
        help="Chon che do sinh du lieu"
    )

    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Seed cho du lieu waveform"
    )

    args = parser.parse_args()

    workloads = load_workloads()
    selected_workload = workloads[args.workload]

    producer = None

    try:
        print("Dang ket noi Kafka...")

        producer = KafkaProducer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            value_serializer=lambda value: json.dumps(
                value,
                ensure_ascii=False
            ).encode("utf-8"),
            acks="all",
            retries=5,
            linger_ms=5
        )

        print("Ket noi Kafka thanh cong!")

                # Ghi nhan thoi diem bat dau
        start_time = datetime.now().astimezone()
        start_perf = time.perf_counter()

        run_id, success, failed, duration = run_workload(
            producer,
            args.workload,
            selected_workload,
            mode=args.mode,
            seed=args.seed
        )

        # Ghi nhan thoi diem ket thuc
        end_time = datetime.now().astimezone()

        # Tinh tong so message du kien
        if "stages" in selected_workload:
            expected_messages = sum(
                stage["duration_seconds"] * stage["message_rate"]
                for stage in selected_workload["stages"]
            )
        else:
            expected_messages = (
                selected_workload["duration_seconds"]
                * selected_workload["message_rate"]
            )

        # Luu ket qua thoi gian
        save_workload_timing(
            run_id=run_id,
            workload_name=args.workload,
            start_time=start_time.isoformat(
                timespec="milliseconds"
            ),
            end_time=end_time.isoformat(
                timespec="milliseconds"
            ),
            duration=time.perf_counter() - start_perf,
            expected_messages=expected_messages,
            success_messages=success,
            failed_messages=failed,
            mode=args.mode
        )

    except Exception as error:
        print("\nLOI:", error)

    finally:
        if producer is not None:
            producer.close()

        print("\nDa dong Kafka Producer.")


if __name__ == "__main__":
    main()
