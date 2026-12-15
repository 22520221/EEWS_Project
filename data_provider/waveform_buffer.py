import math

import numpy as np

from obspy import UTCDateTime


class WaveformBuffer:

    def __init__(
        self,
        sampling_rate,
        window_seconds=10
    ):

        self.sampling_rate = float(
            sampling_rate
        )

        self.window_seconds = float(
            window_seconds
        )

        if (
            not math.isfinite(self.sampling_rate)
            or self.sampling_rate <= 0
        ):
            raise ValueError(
                "Invalid sampling rate"
            )

        if (
            not math.isfinite(self.window_seconds)
            or self.window_seconds <= 0
        ):
            raise ValueError(
                "Invalid window duration"
            )

        samples = (
            self.sampling_rate
            * self.window_seconds
        )

        if not math.isclose(
            samples,
            round(samples),
            rel_tol=0,
            abs_tol=1e-9
        ):
            raise ValueError(
                "Window must contain an integer "
                "number of samples"
            )

        self.window_samples = int(
            round(samples)
        )

        if self.window_samples <= 0:
            raise ValueError(
                "Invalid window sample count"
            )

        self.buffer = np.empty(
            0,
            dtype=np.int64
        )

        self.buffer_start_time = None

        self.expected_next_time = None

        self.total_received_samples = 0

        self.total_emitted_samples = 0

        self.total_emitted_windows = 0

        self.total_discarded_samples = 0

        self.gap_count = 0

        self.overlap_count = 0

    # ======================================
    # BUFFER INFORMATION
    # ======================================

    @property
    def remaining_samples(self):

        return len(self.buffer)

    # ======================================
    # RESET BUFFER
    # ======================================

    def reset_buffer(self):

        self.total_discarded_samples += (
            len(self.buffer)
        )

        self.buffer = np.empty(
            0,
            dtype=np.int64
        )

        self.buffer_start_time = None

        self.expected_next_time = None

    # ======================================
    # ADD NEW SAMPLES
    # ======================================

    def append(
        self,
        samples,
        start_time
    ):

        samples = np.asarray(samples)

        if samples.ndim != 1:

            raise ValueError(
                "Samples must be one-dimensional"
            )

        if len(samples) == 0:

            return []

        if not np.issubdtype(
            samples.dtype,
            np.signedinteger
        ):

            raise ValueError(
                "Expected integer seismic counts"
            )

        samples = samples.astype(
            np.int64,
            copy=False
        )

        start_time = UTCDateTime(
            start_time
        )

        self.total_received_samples += (
            len(samples)
        )

        # Half-sample timing tolerance
        tolerance = (
            0.5 / self.sampling_rate
        )

        # Check continuity between packets
        if self.expected_next_time is not None:

            difference = (
                start_time
                - self.expected_next_time
            )

            if difference > tolerance:

                self.gap_count += 1

                print(
                    f"WARNING: Gap detected | "
                    f"{difference:.6f} seconds"
                )

                self.reset_buffer()

            elif difference < -tolerance:

                self.overlap_count += 1

                print(
                    f"WARNING: Overlap detected | "
                    f"{abs(difference):.6f} seconds"
                )

                # Remove samples already received
                overlap_samples = int(
                    round(
                        abs(difference)
                        * self.sampling_rate
                    )
                )

                discarded = min(
                    overlap_samples,
                    len(samples)
                )

                self.total_discarded_samples += (
                    discarded
                )

                samples = samples[discarded:]

                if len(samples) == 0:

                    return []

                start_time += (
                    discarded
                    / self.sampling_rate
                )

            # Align small timestamp differences
            if self.expected_next_time is not None:

                start_time = (
                    self.expected_next_time
                )

        if self.buffer_start_time is None:

            self.buffer_start_time = start_time

        self.buffer = np.concatenate(
            (
                self.buffer,
                samples
            )
        )

        self.expected_next_time = (
            start_time
            + len(samples) / self.sampling_rate
        )

        return self.extract_windows()

    # ======================================
    # EXTRACT COMPLETE WINDOWS
    # ======================================

    def extract_windows(self):

        windows = []

        while (
            len(self.buffer)
            >= self.window_samples
        ):

            waveform = self.buffer[
                :self.window_samples
            ].copy()

            window_start = (
                self.buffer_start_time
            )

            window_end = (
                window_start
                + (
                    self.window_samples - 1
                ) / self.sampling_rate
            )

            amplitude = max(
                abs(int(value))
                for value in waveform
            )

            window = {

                "waveform_start_time":
                    str(window_start),

                "waveform_end_time":
                    str(window_end),

                "sampling_rate":
                    self.sampling_rate,

                "window_seconds":
                    self.window_seconds,

                "sample_count":
                    self.window_samples,

                "waveform":
                    waveform.tolist(),

                "amplitude":
                    float(amplitude),

                "amplitude_unit":
                    "counts"
            }

            windows.append(window)

            self.buffer = self.buffer[
                self.window_samples:
            ]

            self.buffer_start_time += (
                self.window_samples
                / self.sampling_rate
            )

            self.total_emitted_samples += (
                self.window_samples
            )

            self.total_emitted_windows += 1

        return windows

    # ======================================
    # STATISTICS
    # ======================================

    def get_statistics(self):

        return {

            "received_samples":
                self.total_received_samples,

            "emitted_samples":
                self.total_emitted_samples,

            "emitted_windows":
                self.total_emitted_windows,

            "remaining_samples":
                self.remaining_samples,

            "discarded_samples":
                self.total_discarded_samples,

            "gap_count":
                self.gap_count,

            "overlap_count":
                self.overlap_count
        }
