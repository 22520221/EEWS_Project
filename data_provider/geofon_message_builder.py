import math
import uuid

from datetime import datetime, timezone

from obspy import UTCDateTime


class GEOFONMessageBuilder:

    def __init__(self):

        self.run_id = uuid.uuid4().hex[:8].upper()

        self.sequence = 0

    # ======================================
    # VALIDATE WAVEFORM WINDOW
    # ======================================

    def validate_window(self, window):

        required_fields = (
            "waveform",
            "sampling_rate",
            "sample_count",
            "window_seconds",
            "amplitude",
            "amplitude_unit",
            "waveform_start_time",
            "waveform_end_time"
        )

        for field in required_fields:

            if field not in window:

                raise ValueError(
                    f"Missing field: {field}"
                )

        waveform = window["waveform"]

        if not isinstance(waveform, list):

            raise ValueError(
                "Waveform must be a list"
            )

        if not waveform:

            raise ValueError(
                "Waveform must not be empty"
            )

        if any(
            type(value) is not int
            for value in waveform
        ):

            raise ValueError(
                "Waveform must contain integer counts"
            )

        sample_count = window["sample_count"]

        if (
            type(sample_count) is not int
            or sample_count != len(waveform)
        ):

            raise ValueError(
                "Sample count mismatch"
            )

        sampling_rate = window["sampling_rate"]

        if (
            isinstance(sampling_rate, bool)
            or not isinstance(
                sampling_rate, (int, float)
            )
            or not math.isfinite(sampling_rate)
            or sampling_rate <= 0
        ):

            raise ValueError(
                "Invalid sampling rate"
            )

        window_seconds = window["window_seconds"]

        if (
            isinstance(window_seconds, bool)
            or not isinstance(
                window_seconds, (int, float)
            )
            or not math.isfinite(window_seconds)
            or window_seconds <= 0
        ):

            raise ValueError(
                "Invalid window duration"
            )

        expected_duration = (
            sample_count / sampling_rate
        )

        if not math.isclose(
            window_seconds,
            expected_duration,
            rel_tol=1e-9,
            abs_tol=1e-9
        ):

            raise ValueError(
                "Window duration mismatch"
            )

        expected_amplitude = max(
            abs(value)
            for value in waveform
        )

        amplitude = window["amplitude"]

        if (
            isinstance(amplitude, bool)
            or not isinstance(
                amplitude, (int, float)
            )
            or not math.isfinite(amplitude)
            or amplitude != expected_amplitude
        ):

            raise ValueError(
                "Amplitude mismatch"
            )

        if window["amplitude_unit"] != "counts":

            raise ValueError(
                "Invalid amplitude unit"
            )

        start_time = UTCDateTime(
            window["waveform_start_time"]
        )

        end_time = UTCDateTime(
            window["waveform_end_time"]
        )

        expected_span = (
            sample_count - 1
        ) / sampling_rate

        actual_span = end_time - start_time

        if not math.isclose(
            actual_span,
            expected_span,
            rel_tol=0,
            abs_tol=1e-6
        ):

            raise ValueError(
                "Waveform timestamp mismatch"
            )

    # ======================================
    # VALIDATE STATION METADATA
    # ======================================

    def validate_metadata(
        self,
        network,
        station,
        location,
        channel,
        latitude,
        longitude
    ):

        for field, value in (
            ("network", network),
            ("station", station),
            ("channel", channel)
        ):

            if (
                not isinstance(value, str)
                or not value.strip()
            ):

                raise ValueError(
                    f"Invalid {field}"
                )

        if not isinstance(location, str):

            raise ValueError(
                "Invalid location"
            )

        for field, value, limit in (
            ("latitude", latitude, 90),
            ("longitude", longitude, 180)
        ):

            if value is None:

                continue

            if (
                isinstance(value, bool)
                or not isinstance(
                    value, (int, float)
                )
                or not math.isfinite(value)
                or abs(value) > limit
            ):

                raise ValueError(
                    f"Invalid {field}"
                )

    # ======================================
    # BUILD SEISMIC RAW MESSAGE
    # ======================================

    def build(
        self,
        window,
        network,
        station,
        location,
        channel,
        latitude=None,
        longitude=None
    ):

        self.validate_window(window)

        self.validate_metadata(
            network,
            station,
            location,
            channel,
            latitude,
            longitude
        )

        next_sequence = self.sequence + 1

        timestamp = datetime.now(
            timezone.utc
        ).isoformat(
            timespec="milliseconds"
        ).replace("+00:00", "Z")

        message = {

            "schema_version": "1.0",

            "event_type": "seismic.raw",

            "event_id": (
                f"{self.run_id}-"
                f"{next_sequence:06d}"
            ),

            "run_id": self.run_id,

            "sequence": next_sequence,

            "timestamp": timestamp,

            "station_id": (
                f"{network}.{station}"
            ),

            "network": network,

            "station": station,

            "location": location,

            "channel": channel,

            "latitude": latitude,

            "longitude": longitude,

            "data_source": "geofon",

            "ingestion_mode": "live",

            "signal_type": "unknown",

            "sampling_rate":
                window["sampling_rate"],

            "window_seconds":
                window["window_seconds"],

            "sample_count":
                window["sample_count"],

            "waveform":
                window["waveform"].copy(),

            "amplitude":
                window["amplitude"],

            "amplitude_unit":
                window["amplitude_unit"],

            "waveform_start_time":
                window["waveform_start_time"],

            "waveform_end_time":
                window["waveform_end_time"]
        }

        self.sequence = next_sequence

        return message

    # ======================================
    # KAFKA PARTITION KEY
    # ======================================

    @staticmethod
    def build_message_key(message):

        return ".".join([
            message["network"],
            message["station"],
            message["location"],
            message["channel"]
        ])
