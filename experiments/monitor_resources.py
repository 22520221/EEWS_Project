
import csv
import subprocess
import time
import re
from pathlib import Path
from datetime import datetime


# ==========================================
# CAU HINH
# ==========================================

BASE_DIR = Path(__file__).resolve().parent.parent
RESULTS_DIR = BASE_DIR / "experiments" / "results"

RESULTS_DIR.mkdir(parents=True, exist_ok=True)

START_TIME = datetime.now().astimezone()
FILE_NAME = START_TIME.strftime("resource_monitor_%Y%m%d_%H%M%S.csv")
CSV_FILE = RESULTS_DIR / FILE_NAME

INTERVAL_SECONDS = 1


# ==========================================
# CHUYEN DOI DUNG LUONG RAM
# ==========================================

def parse_memory_to_mib(value):
    value = value.strip()

    match = re.match(
        r"([\d.]+)\s*(B|kB|KB|KiB|MB|MiB|GB|GiB)",
        value,
        re.IGNORECASE
    )

    if not match:
        return 0.0

    number = float(match.group(1))
    unit = match.group(2).lower()

    factors = {
        "b": 1 / (1024 ** 2),
        "kb": 1 / 1024,
        "kib": 1 / 1024,
        "mb": 1,
        "mib": 1,
        "gb": 1024,
        "gib": 1024
    }

    return number * factors[unit]


# ==========================================
# LAY DO LIEU DOCKER
# ==========================================

def get_container_stats():
    command = [
        "docker",
        "stats",
        "--no-stream",
        "--format",
        "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}|{{.MemPerc}}"
    ]

    result = subprocess.run(
        command,
        capture_output=True,
        text=True,
        timeout=15
    )

    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip())

    records = []

    for line in result.stdout.strip().splitlines():
        parts = line.split("|")

        if len(parts) != 4:
            continue

        container_name, cpu, memory, memory_percent = parts
        memory_parts = memory.split("/")

        if len(memory_parts) != 2:
            continue

        records.append({
            "container": container_name,
            "cpu_percent": float(cpu.strip().replace("%", "")),
            "memory_used_mib": parse_memory_to_mib(memory_parts[0]),
            "memory_limit_mib": parse_memory_to_mib(memory_parts[1]),
            "memory_percent": float(
                memory_percent.strip().replace("%", "")
            )
        })

    return records


# ==========================================
# CHUONG TRINH CHINH
# ==========================================

def main():
    print("=" * 55)
    print("EEWS - DOCKER RESOURCE MONITOR")
    print("=" * 55)
    print(f"File ket qua: {CSV_FILE}")
    print(f"Chu ky muc tieu: {INTERVAL_SECONDS} giay")
    print("Nhan Ctrl + C de dung chuong trinh.")
    print("=" * 55)

    fieldnames = [
        "timestamp",
        "sample_duration_seconds",
        "interval_since_previous_seconds",
        "container",
        "cpu_percent",
        "memory_used_mib",
        "memory_limit_mib",
        "memory_percent"
    ]

    sample_count = 0
    previous_sample_time = None
    next_sample_time = time.monotonic()

    try:
        with open(
            CSV_FILE,
            "w",
            newline="",
            encoding="utf-8-sig"
        ) as file:

            writer = csv.DictWriter(file, fieldnames=fieldnames)
            writer.writeheader()

            while True:
                sample_start = time.monotonic()

                try:
                    stats = get_container_stats()

                    sample_end = time.monotonic()
                    sample_duration = sample_end - sample_start

                    timestamp = datetime.now().astimezone().isoformat(
                        timespec="milliseconds"
                    )

                    if previous_sample_time is None:
                        actual_interval = 0.0
                    else:
                        actual_interval = (
                            sample_end - previous_sample_time
                        )

                    if not stats:
                        print(
                            f"[{timestamp}] "
                            "Khong co container dang chay."
                        )
                    else:
                        for item in stats:
                            row = {
                                "timestamp": timestamp,
                                "sample_duration_seconds": round(
                                    sample_duration, 3
                                ),
                                "interval_since_previous_seconds": round(
                                    actual_interval, 3
                                ),
                                **item
                            }

                            writer.writerow(row)

                            print(
                                f"[{timestamp}] "
                                f"{item['container']} | "
                                f"CPU: {item['cpu_percent']:.2f}% | "
                                f"RAM: {item['memory_used_mib']:.2f} MiB | "
                                f"Interval: {actual_interval:.2f}s"
                            )

                        file.flush()
                        sample_count += 1

                    previous_sample_time = sample_end

                except Exception as error:
                    print(f"Loi khi lay Docker stats: {error}")

                # Lich lay mau theo dong ho monotonic,
                # tranh cong don thoi gian xu ly vao chu ky.
                next_sample_time += INTERVAL_SECONDS

                remaining = next_sample_time - time.monotonic()

                if remaining > 0:
                    time.sleep(remaining)
                else:
                    next_sample_time = time.monotonic()

    except KeyboardInterrupt:
        print("\nDa dung Resource Monitor.")

    print(f"So lan lay mau: {sample_count}")
    print(f"File CSV: {CSV_FILE}")


if __name__ == "__main__":
    main()
