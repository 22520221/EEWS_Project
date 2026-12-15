
import argparse
import json
import uuid

from datetime import datetime, timezone
from pathlib import Path

import numpy as np
from obspy import read


BASE_DIR = Path(__file__).resolve().parent

WINDOW_SECONDS = 10


def convert_mseed(
    file_path,
    window_seconds=WINDOW_SECONDS
):
    stream = read(str(file_path))

    if stream.get_gaps():
        raise ValueError(
            "MiniSEED co gap hoac overlap"
        )

    run_id = uuid.uuid4().hex[:8].upper()

    messages = []
    sequence = 1
    remaining_samples = 0

    for trace in stream:

        sampling_rate = float(
            trace.stats.sampling_rate
        )

        window_samples = int(
            sampling_rate * window_seconds
        )

        if window_samples <= 0:
            raise ValueError(
                "Window size khong hop le"
            )

        total_samples = trace.stats.npts

        full_windows = (
            total_samples // window_samples
        )

        remaining_samples += (
            total_samples % window_samples
        )

        for index in range(full_windows):

            start_index = index * window_samples

            end_index = (
                start_index + window_samples
            )

            waveform = trace.data[
                start_index:end_index
            ].astype(np.int64)

            start_time = (
                trace.stats.starttime
                + start_index / sampling_rate
            )

            end_time = (
                trace.stats.starttime
                + (end_index - 1) / sampling_rate
            )

            amplitude = float(
                np.max(np.abs(waveform))
            )

            message = {
                "schema_version": "1.0",
                "event_type": "seismic.raw",

                "event_id": (
                    f"{run_id}-{sequence:06d}"
                ),

                "run_id": run_id,
                "sequence": sequence,

                "timestamp": datetime.now(
                    timezone.utc
                ).isoformat(
                    timespec="milliseconds"
                ).replace("+00:00", "Z"),

                "station_id": (
                    f"{trace.stats.network}."
                    f"{trace.stats.station}"
                ),

                "network": trace.stats.network,
                "station": trace.stats.station,
                "location": trace.stats.location,

                "latitude": None,
                "longitude": None,

                "sampling_rate": sampling_rate,
                "channel": trace.stats.channel,

                "data_source": "geofon",
                "signal_type": "unknown",

                "waveform_start_time": str(
                    start_time
                ),

                "waveform_end_time": str(
                    end_time
                ),

                "window_seconds": (
                    window_samples / sampling_rate
                ),

                "sample_count": len(waveform),

                "waveform": waveform.tolist(),

                "amplitude": amplitude,
                "amplitude_unit": "counts",

                "source_file": Path(
                    file_path
                ).name
            }

            messages.append(message)

            sequence += 1

    return messages, remaining_samples


def main():

    parser = argparse.ArgumentParser(
        description="GEOFON MiniSEED Converter"
    )

    parser.add_argument(
        "--input",
        required=True
    )

    parser.add_argument(
        "--window",
        type=int,
        default=WINDOW_SECONDS
    )

    args = parser.parse_args()

    if args.window <= 0:
        parser.error("Window must be positive")

    input_file = Path(args.input)

    output_file = input_file.with_suffix(
        ".jsonl"
    )

    messages, remaining = convert_mseed(
        input_file,
        window_seconds=args.window
    )

    with open(
        output_file,
        "w",
        encoding="utf-8"
    ) as file:

        for message in messages:

            file.write(
                json.dumps(
                    message,
                    ensure_ascii=False,
                    allow_nan=False
                ) + "\n"
            )

    print("\n--- CONVERSION RESULT ---")

    print("Input file:", input_file)
    print("Output file:", output_file)
    print("Window seconds:", args.window)
    print("Total messages:", len(messages))

    print(
        "Converted samples:",
        sum(m["sample_count"] for m in messages)
    )

    print("Remaining samples:", remaining)

    print(
        "Output file size:",
        output_file.stat().st_size,
        "bytes"
    )

    if messages:

        preview = messages[0].copy()

        preview["waveform"] = (
            preview["waveform"][:10]
        )

        print("\n--- FIRST MESSAGE PREVIEW ---")

        print(
            json.dumps(
                preview,
                indent=4,
                ensure_ascii=False
            )
        )

        print(
            "Note: Only first 10 waveform "
            "samples are displayed."
        )


if __name__ == "__main__":
    main()
