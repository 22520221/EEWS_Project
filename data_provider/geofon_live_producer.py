import argparse
import json
import math
import time

import numpy as np

from obspy import UTCDateTime

from obspy.clients.seedlink.easyseedlink import (
    EasySeedLinkClient
)

if __package__:

    from .waveform_buffer import WaveformBuffer

    from .geofon_message_builder import (
        GEOFONMessageBuilder
    )

    from .geofon_kafka_publisher import (
        GEOFONKafkaPublisher
    )

else:

    from waveform_buffer import WaveformBuffer

    from geofon_message_builder import (
        GEOFONMessageBuilder
    )

    from geofon_kafka_publisher import (
        GEOFONKafkaPublisher
    )


# ==========================================
# DEFAULT CONFIGURATION
# ==========================================

DEFAULT_SEEDLINK_SERVER = "geofon.gfz.de:18000"

DEFAULT_NETWORK = "GE"

DEFAULT_STATION = "MORC"

DEFAULT_CHANNEL = "BHZ"

DEFAULT_SEEDLINK_TIMEOUT = 30

DEFAULT_WINDOW_SECONDS = 10

DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092"

DEFAULT_TOPIC = "seismic_raw_geofon_test"

DEFAULT_MAX_WINDOWS = 0


# ==========================================
# CUSTOM STOP EXCEPTION
# ==========================================

class LiveProducerStop(Exception):

    """Stop the streaming loop safely."""

    pass


# ==========================================
# GEOFON SEEDLINK CLIENT
# ==========================================

class GEOFONLiveClient(EasySeedLinkClient):

    def __init__(
        self,
        server_url=DEFAULT_SEEDLINK_SERVER,
        network=DEFAULT_NETWORK,
        station=DEFAULT_STATION,
        channel=DEFAULT_CHANNEL,
        seedlink_timeout=DEFAULT_SEEDLINK_TIMEOUT
    ):

        # Validate configuration

        for name, value in (
            ("server_url", server_url),
            ("network", network),
            ("station", station),
            ("channel", channel)
        ):

            if (
                not isinstance(value, str)
                or not value.strip()
            ):

                raise ValueError(
                    f"Invalid configuration: {name}"
                )

        if (
            isinstance(seedlink_timeout, bool)
            or not isinstance(
                seedlink_timeout, (int, float)
            )
            or not math.isfinite(seedlink_timeout)
            or seedlink_timeout <= 0
        ):

            raise ValueError(
                "Invalid SeedLink timeout"
            )

        self.server_url = server_url

        self.network = network

        self.station = station

        self.channel = channel

        self.seedlink_timeout = seedlink_timeout

        # Streaming state

        self.packet_count = 0

        self.sample_count = 0

        self.seedlink_error_count = 0

        self.sampling_rate = None

        self.trace_id = None

        self.first_waveform_time = None

        self.last_waveform_time = None

        self.streaming_start_time = None

        self.streaming_end_time = None

        self.terminated = False

        self.stop_reason = None

        # Disable automatic connection

        super().__init__(
            server_url,
            autoconnect=False
        )

        # Workaround verified with ObsPy 1.5.2

        self.conn.timeout = seedlink_timeout


    # ======================================
    # CONNECT AND SELECT STREAM
    # ======================================

    def connect_stream(self):

        print("Connecting to GEOFON...")

        print("Server:", self.server_url)

        print(
            "SeedLink timeout:",
            self.seedlink_timeout
        )

        self.connect()

        print("Connected to GEOFON!")

        self.select_stream(
            self.network,
            self.station,
            self.channel
        )

        print(
            "Selected stream:",
            f"{self.network}."
            f"{self.station}."
            f"{self.channel}"
        )


    # ======================================
    # VALIDATE TRACE
    # ======================================

    def validate_trace(self, trace):

        if trace.stats.network != self.network:

            raise ValueError(
                "Unexpected network"
            )

        if trace.stats.station != self.station:

            raise ValueError(
                "Unexpected station"
            )

        if trace.stats.channel != self.channel:

            raise ValueError(
                "Unexpected channel"
            )

        sampling_rate = float(
            trace.stats.sampling_rate
        )

        if (
            not math.isfinite(sampling_rate)
            or sampling_rate <= 0
        ):

            raise ValueError(
                "Invalid sampling rate"
            )

        samples = np.asarray(trace.data)

        if samples.ndim != 1:

            raise ValueError(
                "Expected one-dimensional waveform"
            )

        if len(samples) == 0:

            raise ValueError(
                "Empty waveform"
            )

        if len(samples) != trace.stats.npts:

            raise ValueError(
                "Trace sample count mismatch"
            )

        if not np.issubdtype(
            samples.dtype,
            np.signedinteger
        ):

            raise ValueError(
                "Expected integer seismic counts"
            )

        if self.trace_id is not None:

            if trace.id != self.trace_id:

                raise ValueError(
                    "Unexpected trace ID change"
                )

        if self.sampling_rate is not None:

            if not math.isclose(
                sampling_rate,
                self.sampling_rate,
                rel_tol=0,
                abs_tol=1e-9
            ):

                raise ValueError(
                    "Unexpected sampling rate change"
                )

        expected_end_time = (
            trace.stats.starttime
            + (len(samples) - 1) / sampling_rate
        )

        if abs(
            trace.stats.endtime
            - expected_end_time
        ) > 1e-6:

            raise ValueError(
                "Trace timestamp mismatch"
            )

        return np.ascontiguousarray(
            samples,
            dtype=np.int64
        )


    # ======================================
    # PROCESS INCOMING TRACE
    # ======================================

    def on_data(self, trace):

        received_at = UTCDateTime()

        samples = self.validate_trace(trace)

        if self.trace_id is None:

            self.trace_id = trace.id

            self.sampling_rate = float(
                trace.stats.sampling_rate
            )

            self.first_waveform_time = (
                trace.stats.starttime
            )

            print("\n--- STREAM INITIALIZED ---")

            print("Trace ID:", self.trace_id)

            print(
                "Sampling rate:",
                self.sampling_rate
            )

        self.packet_count += 1

        self.sample_count += len(samples)

        self.last_waveform_time = (
            trace.stats.endtime
        )

        packet_age_seconds = (
            received_at
            - trace.stats.endtime
        )

        print(
            f"\nPACKET {self.packet_count:04d} | "
            f"Trace: {trace.id} | "
            f"Samples: {len(samples)} | "
            f"Total samples: {self.sample_count}"
        )

        print(
            "Waveform start:",
            trace.stats.starttime
        )

        print(
            "Waveform end:",
            trace.stats.endtime
        )

        print("Received at:", received_at)

        print(
            "Packet age:",
            round(packet_age_seconds, 4),
            "seconds"
        )

        # Delegate waveform processing

        self.process_trace(
            trace,
            samples,
            received_at
        )


    # ======================================
    # WAVEFORM PROCESSING HOOK
    # ======================================

    def process_trace(
        self,
        trace,
        samples,
        received_at
    ):

        # Buffer, Message Builder and Kafka
        # Publisher will be integrated here.

        pass


    # ======================================
    # SEEDLINK ERROR CALLBACK
    # ======================================

    def on_seedlink_error(self):

        self.seedlink_error_count += 1

        print(
            "WARNING: SeedLink error | "
            f"Count: {self.seedlink_error_count}"
        )


    # ======================================
    # SEEDLINK TERMINATION CALLBACK
    # ======================================

    def on_terminate(self):

        self.terminated = True

        self.stop_reason = "seedlink_terminated"

        print("SeedLink streaming terminated.")


    # ======================================
    # START STREAMING
    # ======================================

    def start_streaming(self):

        self.streaming_start_time = (
            time.perf_counter()
        )

        print("\nWaiting for seismic data...")

        try:

            self.run()

        except LiveProducerStop as error:

            self.stop_reason = str(error)

            print(
                "\nStreaming stopped:",
                self.stop_reason
            )

        except KeyboardInterrupt:

            self.stop_reason = "keyboard_interrupt"

            print("\nStreaming interrupted.")

        except Exception:

            self.stop_reason = "streaming_error"

            raise

        finally:

            self.streaming_end_time = (
                time.perf_counter()
            )


    # ======================================
    # STREAMING STATISTICS
    # ======================================

    def get_statistics(self):

        duration = 0.0

        if self.streaming_start_time is not None:

            end_time = self.streaming_end_time

            if end_time is None:

                end_time = time.perf_counter()

            duration = (
                end_time
                - self.streaming_start_time
            )

        return {

            "server": self.server_url,

            "trace_id": self.trace_id,

            "sampling_rate": self.sampling_rate,

            "received_packets": self.packet_count,

            "received_samples": self.sample_count,

            "seedlink_errors": self.seedlink_error_count,

            "first_waveform_time": (
                str(self.first_waveform_time)
                if self.first_waveform_time is not None
                else None
            ),

            "last_waveform_time": (
                str(self.last_waveform_time)
                if self.last_waveform_time is not None
                else None
            ),

            "streaming_duration_seconds": round(
                duration, 4
            ),

            "terminated": self.terminated,

            "stop_reason": self.stop_reason
        }



# ==========================================
# GEOFON LIVE PRODUCER
# ==========================================

class GEOFONLiveProducer(GEOFONLiveClient):

    def __init__(
        self,
        server_url=DEFAULT_SEEDLINK_SERVER,
        network=DEFAULT_NETWORK,
        station=DEFAULT_STATION,
        channel=DEFAULT_CHANNEL,
        seedlink_timeout=DEFAULT_SEEDLINK_TIMEOUT,
        window_seconds=DEFAULT_WINDOW_SECONDS,
        bootstrap_servers=DEFAULT_BOOTSTRAP_SERVERS,
        topic=DEFAULT_TOPIC,
        max_windows=DEFAULT_MAX_WINDOWS
    ):

        # Validate window duration

        if (
            isinstance(window_seconds, bool)
            or not isinstance(
                window_seconds, (int, float)
            )
            or not math.isfinite(window_seconds)
            or window_seconds < 5
        ):

            raise ValueError(
                "Window duration must be at least 5 seconds"
            )

        # Validate maximum windows

        if (
            type(max_windows) is not int
            or max_windows < 0
        ):

            raise ValueError(
                "Max windows must be a non-negative integer"
            )

        super().__init__(
            server_url=server_url,
            network=network,
            station=station,
            channel=channel,
            seedlink_timeout=seedlink_timeout
        )

        self.window_seconds = float(
            window_seconds
        )

        self.max_windows = max_windows

        self.bootstrap_servers = bootstrap_servers

        self.topic = topic

        # Initialize core components

        self.waveform_buffer = None

        self.message_builder = (
            GEOFONMessageBuilder()
        )

        self.publisher = GEOFONKafkaPublisher(
            bootstrap_servers=bootstrap_servers,
            topic=topic
        )

        # Processing statistics

        self.generated_windows = 0

        self.generated_messages = 0

        self.generated_samples = 0

        self.skipped_windows = 0

        self.skipped_samples = 0

        self.published_samples = 0

        self.total_processing_time_ms = 0.0

        self.max_processing_time_ms = 0.0


    # ======================================
    # INITIALIZE WAVEFORM BUFFER
    # ======================================

    def initialize_buffer(self):

        if self.waveform_buffer is not None:

            return

        if self.sampling_rate is None:

            raise RuntimeError(
                "Sampling rate is not initialized"
            )

        self.waveform_buffer = WaveformBuffer(
            sampling_rate=self.sampling_rate,
            window_seconds=self.window_seconds
        )

        print("\n--- WAVEFORM BUFFER INITIALIZED ---")

        print(
            "Sampling rate:",
            self.sampling_rate
        )

        print(
            "Window seconds:",
            self.window_seconds
        )

        print(
            "Samples per window:",
            self.waveform_buffer.window_samples
        )



    # ======================================
    # PROCESS INCOMING SEISMIC DATA
    # ======================================

    def process_trace(
        self,
        trace,
        samples,
        received_at
    ):

        if (
            self.publisher.producer is None
            or self.publisher.closed
            or self.publisher.faulted
        ):

            raise RuntimeError(
                "Kafka Publisher is not ready"
            )

        # Initialize buffer on first trace

        self.initialize_buffer()

        # Append incoming samples

        windows = self.waveform_buffer.append(
            samples=samples,
            start_time=trace.stats.starttime
        )

        self.generated_windows += len(windows)

        self.generated_samples += sum(
            window["sample_count"]
            for window in windows
        )

        print(
            f"Generated windows: {len(windows)} | "
            f"Remaining samples: "
            f"{self.waveform_buffer.remaining_samples}"
        )

        # Process each complete window

        for index, window in enumerate(windows):

            # Check maximum published windows

            if (
                self.max_windows > 0
                and self.publisher.successful_messages
                >= self.max_windows
            ):

                remaining_windows = windows[index:]

                self.skipped_windows += len(
                    remaining_windows
                )

                self.skipped_samples += sum(
                    item["sample_count"]
                    for item in remaining_windows
                )

                raise LiveProducerStop(
                    "max_windows_reached"
                )

            start_time = time.perf_counter()

            # Build normalized JSON message

            message = self.message_builder.build(
                window=window,
                network=trace.stats.network,
                station=trace.stats.station,
                location=trace.stats.location,
                channel=trace.stats.channel
            )

            self.generated_messages += 1

            # Publish and wait for Kafka ACK

            acknowledgement = self.publisher.publish(
                message
            )

            self.published_samples += (
                message["sample_count"]
            )

            processing_time_ms = (
                time.perf_counter() - start_time
            ) * 1000

            self.total_processing_time_ms += (
                processing_time_ms
            )

            self.max_processing_time_ms = max(
                self.max_processing_time_ms,
                processing_time_ms
            )

            # Measure waveform age after Kafka ACK

            waveform_age_seconds = (
                UTCDateTime()
                - UTCDateTime(
                    message["waveform_end_time"]
                )
            )

            print(
                f"PUBLISHED | "
                f"{message['event_id']} | "
                f"Samples: {message['sample_count']} | "
                f"Processing: {processing_time_ms:.3f} ms | "
                f"Waveform age: "
                f"{waveform_age_seconds:.3f} s"
            )

        # Stop immediately after reaching the limit

        if (
            self.max_windows > 0
            and self.publisher.successful_messages
            >= self.max_windows
        ):

            raise LiveProducerStop(
                "max_windows_reached"
            )


    # ======================================
    # CONNECT KAFKA PUBLISHER
    # ======================================

    def connect_publisher(self):

        self.publisher.connect()


    # ======================================
    # PRODUCER STATISTICS
    # ======================================

    def get_producer_statistics(self):

        buffer_statistics = None

        if self.waveform_buffer is not None:

            buffer_statistics = (
                self.waveform_buffer.get_statistics()
            )

        average_processing_time = 0.0

        if self.publisher.successful_messages > 0:

            average_processing_time = (
                self.total_processing_time_ms
                / self.publisher.successful_messages
            )

        return {

            "run_id": self.message_builder.run_id,

            "window_seconds": self.window_seconds,

            "max_windows": self.max_windows,

            "generated_windows": self.generated_windows,

            "generated_messages": self.generated_messages,

            "generated_samples": self.generated_samples,

            "skipped_windows": self.skipped_windows,

            "skipped_samples": self.skipped_samples,

            "published_samples": self.published_samples,

            "average_processing_time_ms": round(
                average_processing_time, 4
            ),

            "max_processing_time_ms": round(
                self.max_processing_time_ms, 4
            ),

            "seedlink": self.get_statistics(),

            "waveform_buffer": buffer_statistics,

            "kafka_publisher": (
                self.publisher.get_statistics()
            )
        }


# ==========================================
# COMMAND LINE ARGUMENT VALIDATION
# ==========================================

def non_empty_string(value):

    value = value.strip()

    if not value:

        raise argparse.ArgumentTypeError(
            "Value must not be empty"
        )

    return value


def positive_float(value):

    try:

        number = float(value)

    except ValueError:

        raise argparse.ArgumentTypeError(
            "Expected a numeric value"
        )

    if (
        not math.isfinite(number)
        or number <= 0
    ):

        raise argparse.ArgumentTypeError(
            "Value must be finite and greater than 0"
        )

    return number


def valid_window_seconds(value):

    number = positive_float(value)

    if number < 5:

        raise argparse.ArgumentTypeError(
            "Window duration must be at least 5 seconds"
        )

    return number


def non_negative_integer(value):

    try:

        number = int(value)

    except ValueError:

        raise argparse.ArgumentTypeError(
            "Expected an integer"
        )

    if number < 0:

        raise argparse.ArgumentTypeError(
            "Value must be a non-negative integer"
        )

    return number

# ==========================================
# COMMAND LINE ARGUMENT PARSER
# ==========================================

def build_argument_parser():

    parser = argparse.ArgumentParser(
        description=(
            "GEOFON Real-Time Seismic Data Producer"
        ),
        formatter_class=(
            argparse.ArgumentDefaultsHelpFormatter
        )
    )

    # SeedLink configuration

    parser.add_argument(
        "--server",
        type=non_empty_string,
        default=DEFAULT_SEEDLINK_SERVER,
        help="GEOFON SeedLink server"
    )

    parser.add_argument(
        "--network",
        type=non_empty_string,
        default=DEFAULT_NETWORK,
        help="Seismic network code"
    )

    parser.add_argument(
        "--station",
        type=non_empty_string,
        default=DEFAULT_STATION,
        help="Seismic station code"
    )

    parser.add_argument(
        "--channel",
        type=non_empty_string,
        default=DEFAULT_CHANNEL,
        help="Seismic channel code"
    )

    parser.add_argument(
        "--seedlink-timeout",
        type=positive_float,
        default=DEFAULT_SEEDLINK_TIMEOUT,
        help="SeedLink timeout in seconds"
    )

    # Waveform configuration

    parser.add_argument(
        "--window-seconds",
        type=valid_window_seconds,
        default=DEFAULT_WINDOW_SECONDS,
        help="Waveform window duration in seconds"
    )

    # Kafka configuration

    parser.add_argument(
        "--bootstrap-servers",
        type=non_empty_string,
        default=DEFAULT_BOOTSTRAP_SERVERS,
        help="Kafka bootstrap servers"
    )

    parser.add_argument(
        "--topic",
        type=non_empty_string,
        default=DEFAULT_TOPIC,
        help="Kafka destination topic"
    )

    # Streaming control

    parser.add_argument(
        "--max-windows",
        type=non_negative_integer,
        default=DEFAULT_MAX_WINDOWS,
        help=(
            "Maximum successfully published windows "
            "(0 means unlimited)"
        )
    )

    return parser


def parse_arguments(argv=None):

    parser = build_argument_parser()

    return parser.parse_args(argv)

# ==========================================
# DISPLAY SESSION CONFIGURATION
# ==========================================

def print_session_configuration(args):

    print("=" * 60)
    print("GEOFON REAL-TIME SEISMIC DATA PRODUCER")
    print("=" * 60)

    print("SeedLink server:", args.server)
    print("Network:", args.network)
    print("Station:", args.station)
    print("Channel:", args.channel)

    print(
        "SeedLink timeout:",
        args.seedlink_timeout,
        "seconds"
    )

    print(
        "Window duration:",
        args.window_seconds,
        "seconds"
    )

    print(
        "Kafka bootstrap servers:",
        args.bootstrap_servers
    )

    print("Kafka topic:", args.topic)

    print(
        "Max windows:",
        args.max_windows
        if args.max_windows > 0
        else "Unlimited"
    )

    print("=" * 60)


# ==========================================
# SAFE RESOURCE CLEANUP
# ==========================================

def close_producer_resources(producer):

    cleanup_errors = []

    print("\n--- CLOSING CONNECTIONS ---")

    # Close SeedLink connection

    try:

        producer.close()

        print("SeedLink connection closed.")

    except (Exception, KeyboardInterrupt) as error:

        cleanup_errors.append(
            f"SeedLink cleanup error: {error}"
        )

        print(
            "WARNING: SeedLink cleanup failed:",
            error
        )

    # Close Kafka Publisher

    try:

        producer.publisher.close()

    except (Exception, KeyboardInterrupt) as error:

        cleanup_errors.append(
            f"Kafka cleanup error: {error}"
        )

        print(
            "WARNING: Kafka cleanup failed:",
            error
        )

    return cleanup_errors



# ==========================================
# SESSION INTEGRITY CHECK
# ==========================================

def evaluate_session_integrity(stats):

    seedlink = stats["seedlink"]

    buffer_stats = stats["waveform_buffer"]

    kafka = stats["kafka_publisher"]

    generated_windows = stats["generated_windows"]

    generated_messages = stats["generated_messages"]

    generated_samples = stats["generated_samples"]

    published_samples = stats["published_samples"]

    skipped_windows = stats["skipped_windows"]

    skipped_samples = stats["skipped_samples"]

    successful_messages = kafka["successful_messages"]

    # Unconfirmed data

    unconfirmed_windows = (
        generated_windows
        - successful_messages
        - skipped_windows
    )

    unconfirmed_samples = (
        generated_samples
        - published_samples
        - skipped_samples
    )

    checks = {}

    # ======================================
    # CHECK BUFFER INTEGRITY
    # ======================================

    checks["buffer_initialized"] = (
        buffer_stats is not None
    )

    if buffer_stats is not None:

        checks["input_sample_balance"] = (

            buffer_stats["received_samples"]

            ==

            buffer_stats["emitted_samples"]
            + buffer_stats["remaining_samples"]
            + buffer_stats["discarded_samples"]
        )

        checks["seedlink_buffer_consistency"] = (

            seedlink["received_samples"]

            ==

            buffer_stats["received_samples"]
        )

        checks["generated_window_consistency"] = (

            generated_windows

            ==

            buffer_stats["emitted_windows"]
        )

        checks["generated_sample_consistency"] = (

            generated_samples

            ==

            buffer_stats["emitted_samples"]
        )

        checks["window_sample_consistency"] = (

            generated_samples

            ==

            generated_windows
            * round(
                seedlink["sampling_rate"]
                * stats["window_seconds"]
            )
        )

    else:

        checks["input_sample_balance"] = False

        checks["seedlink_buffer_consistency"] = False

        checks["generated_window_consistency"] = False

        checks["generated_sample_consistency"] = False

        checks["window_sample_consistency"] = False

    # ======================================
    # CHECK OUTPUT INTEGRITY
    # ======================================

    checks["output_sample_balance"] = (

        generated_samples

        ==

        published_samples
        + skipped_samples
    )

    checks["output_window_balance"] = (

        generated_windows

        ==

        successful_messages
        + skipped_windows
    )

    checks["no_unconfirmed_data"] = (

        unconfirmed_windows == 0

        and

        unconfirmed_samples == 0
    )

    checks["message_generation_consistency"] = (

        generated_messages

        ==

        kafka["attempted_messages"]
    )

    checks["kafka_message_balance"] = (

        kafka["attempted_messages"]

        ==

        kafka["successful_messages"]
        + kafka["failed_messages"]
    )

    checks["partition_distribution_balance"] = (

        sum(
            kafka["partition_distribution"].values()
        )

        ==

        successful_messages
    )

    # ======================================
    # CHECK SESSION HEALTH
    # ======================================

    checks["data_received"] = (

        seedlink["received_packets"] > 0

        and

        seedlink["received_samples"] > 0
    )

    checks["messages_published"] = (
        successful_messages > 0
    )

    checks["no_failed_messages"] = (
        kafka["failed_messages"] == 0
    )

    checks["publisher_healthy"] = (
        not kafka["faulted"]
    )

    checks["publisher_closed"] = (
        kafka["closed"]
    )

    checks["no_seedlink_errors"] = (
        seedlink["seedlink_errors"] == 0
    )

    # ======================================
    # CHECK MAX WINDOWS
    # ======================================

    max_windows = stats["max_windows"]

    if max_windows > 0:

        checks["max_windows_not_exceeded"] = (
            successful_messages <= max_windows
        )

        if seedlink["stop_reason"] == "max_windows_reached":

            checks["max_windows_target_reached"] = (
                successful_messages == max_windows
            )

    # ======================================
    # FINAL INTEGRITY RESULT
    # ======================================

    passed_checks = sum(
        1
        for passed in checks.values()
        if passed
    )

    total_checks = len(checks)

    return {

        "checks": checks,

        "passed_checks": passed_checks,

        "total_checks": total_checks,

        "failed_checks": [
            name
            for name, passed in checks.items()
            if not passed
        ],

        "unconfirmed_windows": unconfirmed_windows,

        "unconfirmed_samples": unconfirmed_samples,

        "integrity_passed": all(checks.values())
    }


# ==========================================
# SESSION SUMMARY
# ==========================================

def print_session_summary(
    stats,
    integrity,
    exit_code,
    session_duration,
    error_message=None,
    cleanup_errors=None
):

    seedlink = stats["seedlink"]

    buffer_stats = stats["waveform_buffer"]

    kafka = stats["kafka_publisher"]

    print("\n" + "=" * 60)

    print("GEOFON LIVE PRODUCER SESSION SUMMARY")

    print("=" * 60)

    print("Run ID:", stats["run_id"])

    print("Stop reason:", seedlink["stop_reason"])

    print("Exit code:", exit_code)

    print(
        "Session duration:",
        round(session_duration, 4),
        "seconds"
    )

    print("Trace ID:", seedlink["trace_id"])

    print(
        "Sampling rate:",
        seedlink["sampling_rate"],
        "Hz"
    )

    print(
        "Window duration:",
        stats["window_seconds"],
        "seconds"
    )

    print(
        "Max windows:",
        stats["max_windows"]
        if stats["max_windows"] > 0
        else "Unlimited"
    )

    # ======================================
    # SEEDLINK STATISTICS
    # ======================================

    print("\n--- SEEDLINK STATISTICS ---")

    print("Server:", seedlink["server"])

    print(
        "Received packets:",
        seedlink["received_packets"]
    )

    print(
        "Received samples:",
        seedlink["received_samples"]
    )

    print(
        "SeedLink errors:",
        seedlink["seedlink_errors"]
    )

    print(
        "First waveform time:",
        seedlink["first_waveform_time"]
    )

    print(
        "Last waveform time:",
        seedlink["last_waveform_time"]
    )

    print(
        "Streaming duration:",
        seedlink["streaming_duration_seconds"],
        "seconds"
    )

    # ======================================
    # WAVEFORM BUFFER STATISTICS
    # ======================================

    print("\n--- WAVEFORM BUFFER STATISTICS ---")

    if buffer_stats is not None:

        for key, value in buffer_stats.items():

            label = key.replace("_", " ").capitalize()

            print(f"{label}: {value}")

    else:

        print("Waveform Buffer not initialized.")

    # ======================================
    # KAFKA STATISTICS
    # ======================================

    print("\n--- KAFKA STATISTICS ---")

    print("Topic:", kafka["topic"])

    print(
        "Generated windows:",
        stats["generated_windows"]
    )

    print(
        "Generated messages:",
        stats["generated_messages"]
    )

    print(
        "Generated samples:",
        stats["generated_samples"]
    )

    print(
        "Attempted messages:",
        kafka["attempted_messages"]
    )

    print(
        "Successful messages:",
        kafka["successful_messages"]
    )

    print(
        "Failed messages:",
        kafka["failed_messages"]
    )

    print(
        "Published samples:",
        stats["published_samples"]
    )

    print(
        "Skipped windows:",
        stats["skipped_windows"]
    )

    print(
        "Skipped samples:",
        stats["skipped_samples"]
    )

    print(
        "Unconfirmed windows:",
        integrity["unconfirmed_windows"]
    )

    print(
        "Unconfirmed samples:",
        integrity["unconfirmed_samples"]
    )

    print(
        "Average ACK time:",
        kafka["average_ack_time_ms"],
        "ms"
    )

    print(
        "Maximum ACK time:",
        kafka["max_ack_time_ms"],
        "ms"
    )

    print(
        "Partition distribution:",
        kafka["partition_distribution"]
    )

    print(
        "Last offsets:",
        kafka["last_offsets"]
    )

    print("Publisher faulted:", kafka["faulted"])

    print("Publisher closed:", kafka["closed"])

    # ======================================
    # PROCESSING STATISTICS
    # ======================================

    print("\n--- PROCESSING STATISTICS ---")

    print(
        "Average processing time:",
        stats["average_processing_time_ms"],
        "ms"
    )

    print(
        "Maximum processing time:",
        stats["max_processing_time_ms"],
        "ms"
    )

    streaming_duration = (
        seedlink["streaming_duration_seconds"]
    )

    throughput = 0.0

    if streaming_duration > 0:

        throughput = (
            kafka["successful_messages"]
            / streaming_duration
        )

    print(
        "Average streaming throughput:",
        round(throughput, 4),
        "msg/s"
    )

    # ======================================
    # INTEGRITY CHECK RESULTS
    # ======================================

    print("\n--- INTEGRITY CHECK ---")

    for name, passed in integrity["checks"].items():

        label = name.replace("_", " ").capitalize()

        status = "PASS" if passed else "FAIL"

        print(f"{label}: {status}")

    print(
        "\nPassed checks:",
        f"{integrity['passed_checks']}/"
        f"{integrity['total_checks']}"
    )

    print(
        "Integrity result:",
        "PASS"
        if integrity["integrity_passed"]
        else "FAIL"
    )

    # ======================================
    # ERROR INFORMATION
    # ======================================

    if error_message is not None:

        print("\nError:", error_message)

    if cleanup_errors:

        print("\nCleanup errors:")

        for error in cleanup_errors:

            print("-", error)

    # ======================================
    # FINAL SESSION RESULT
    # ======================================

    print("\n" + "=" * 60)

    if (
        exit_code == 0
        and integrity["integrity_passed"]
    ):

        print("SESSION STATUS: COMPLETED")

        print("FINAL RESULT: PASS")

    elif exit_code == 130:

        print("SESSION STATUS: INTERRUPTED")

        print("FINAL RESULT: INTERRUPTED")

    else:

        print("SESSION STATUS: FAILED")

        print("FINAL RESULT: FAIL")

    print("=" * 60)


# ==========================================
# MAIN APPLICATION
# ==========================================

def main(argv=None):

    args = parse_arguments(argv)

    print_session_configuration(args)

    producer = None

    exit_code = 1

    stop_reason = None

    error_message = None

    cleanup_errors = []

    current_stage = "initialization"

    session_start_time = time.perf_counter()

    try:

        # ==================================
        # INITIALIZE LIVE PRODUCER
        # ==================================

        producer = GEOFONLiveProducer(
            server_url=args.server,
            network=args.network,
            station=args.station,
            channel=args.channel,
            seedlink_timeout=args.seedlink_timeout,
            window_seconds=args.window_seconds,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.topic,
            max_windows=args.max_windows
        )

        print(
            "\nRun ID:",
            producer.message_builder.run_id
        )

        # ==================================
        # CONNECT KAFKA
        # ==================================

        current_stage = "kafka_connection"

        producer.connect_publisher()

        # ==================================
        # CONNECT SEEDLINK
        # ==================================

        current_stage = "seedlink_connection"

        producer.connect_stream()

        # ==================================
        # START STREAMING
        # ==================================

        current_stage = "streaming"

        producer.start_streaming()

        # ==================================
        # EVALUATE STOP CONDITION
        # ==================================

        stop_reason = producer.stop_reason

        successful_messages = (
            producer.publisher.successful_messages
        )

        if (
            stop_reason == "max_windows_reached"
            and args.max_windows > 0
            and successful_messages == args.max_windows
            and producer.publisher.failed_messages == 0
            and not producer.publisher.faulted
        ):

            exit_code = 0

        elif stop_reason == "keyboard_interrupt":

            if (
                producer.publisher.faulted
                or producer.publisher.failed_messages > 0
            ):

                exit_code = 1

                stop_reason = "publish_interrupted"

            else:

                exit_code = 130

        else:

            exit_code = 1

            if stop_reason is None:

                stop_reason = "unexpected_stop"

    except KeyboardInterrupt:

        stop_reason = "keyboard_interrupt"

        exit_code = 130

        print("\nApplication interrupted.")

    except Exception as error:

        stop_reason = f"{current_stage}_error"

        error_message = (
            f"{type(error).__name__}: {error}"
        )

        exit_code = 1

        print("\nAPPLICATION ERROR")

        print("Stage:", current_stage)

        print("Error:", error_message)

    finally:

        # ==================================
        # CLOSE ALL RESOURCES
        # ==================================

        if producer is not None:

            cleanup_errors = (
                close_producer_resources(producer)
            )

            if cleanup_errors:

                if exit_code == 0:

                    stop_reason = "cleanup_error"

                exit_code = 1

            producer.stop_reason = stop_reason


        # ==================================
        # SESSION STATISTICS
        # ==================================

        session_duration = (
            time.perf_counter()
            - session_start_time
        )

        if producer is not None:

            statistics = (
                producer.get_producer_statistics()
            )

            integrity = (
                evaluate_session_integrity(
                    statistics
                )
            )

            # Never report success if integrity fails

            if (
                exit_code == 0
                and not integrity["integrity_passed"]
            ):

                exit_code = 1

                stop_reason = "integrity_check_failed"

                producer.stop_reason = stop_reason

                statistics["seedlink"]["stop_reason"] = (
                    stop_reason
                )

            print_session_summary(
                stats=statistics,
                integrity=integrity,
                exit_code=exit_code,
                session_duration=session_duration,
                error_message=error_message,
                cleanup_errors=cleanup_errors
            )

        else:

            print("\n" + "=" * 60)

            print("APPLICATION SESSION SUMMARY")

            print("=" * 60)

            print("Stop reason:", stop_reason)

            print("Exit code:", exit_code)

            print(
                "Session duration:",
                round(session_duration, 4),
                "seconds"
            )

            if error_message is not None:

                print("Error:", error_message)

            if exit_code == 130:

                print("SESSION STATUS: INTERRUPTED")

                print("FINAL RESULT: INTERRUPTED")

            else:

                print("SESSION STATUS: FAILED")

                print("FINAL RESULT: FAIL")

            print("=" * 60)

    return exit_code


# ==========================================
# APPLICATION ENTRY POINT
# ==========================================

if __name__ == "__main__":

    raise SystemExit(main())