import json
import math
import time

from kafka import KafkaProducer


DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092"

DEFAULT_TOPIC = "seismic_raw_geofon_test"

DEFAULT_ACK_TIMEOUT = 70


class GEOFONKafkaPublisher:

    def __init__(
        self,
        bootstrap_servers=DEFAULT_BOOTSTRAP_SERVERS,
        topic=DEFAULT_TOPIC,
        ack_timeout=DEFAULT_ACK_TIMEOUT
    ):

        if not isinstance(topic, str) or not topic.strip():

            raise ValueError("Invalid Kafka topic")

        if (
            isinstance(ack_timeout, bool)
            or not isinstance(ack_timeout, (int, float))
            or not math.isfinite(ack_timeout)
            or ack_timeout <= 0
        ):

            raise ValueError("Invalid ACK timeout")

        self.bootstrap_servers = bootstrap_servers

        self.topic = topic

        self.ack_timeout = ack_timeout

        self.producer = None

        self.closed = False

        self.faulted = False

        # Delivery statistics

        self.attempted_messages = 0

        self.successful_messages = 0

        self.failed_messages = 0

        self.total_ack_time_ms = 0.0

        self.max_ack_time_ms = 0.0

        self.partition_counts = {}

        self.last_offsets = {}

    # ======================================
    # CONNECT TO KAFKA
    # ======================================

    def connect(self):

        if self.closed:

            raise RuntimeError(
                "Publisher is already closed"
            )

        if self.faulted:

            raise RuntimeError(
                "Publisher is in a failed state"
            )

        if self.producer is not None:

            return

        print("Connecting to Kafka...")

        producer = KafkaProducer(

            bootstrap_servers=self.bootstrap_servers,

            client_id="geofon-live-publisher",

            enable_idempotence=True,

            acks="all",

            max_in_flight_requests_per_connection=1,

            linger_ms=0,

            request_timeout_ms=30000,

            delivery_timeout_ms=60000,

            max_block_ms=10000,

            allow_auto_create_topics=False,

            key_serializer=None,

            value_serializer=None
        )

        try:

            partitions = producer.partitions_for(
                self.topic
            )

            if not partitions:

                raise RuntimeError(
                    f"Kafka topic not found: {self.topic}"
                )

        except BaseException:

            producer.close(timeout=10)

            raise

        self.producer = producer

        print("Kafka Publisher connected!")

        print("Bootstrap servers:", self.bootstrap_servers)

        print("Topic:", self.topic)

        print("Partitions:", sorted(partitions))

        print("Idempotence: Enabled")

    # ======================================
    # BUILD PARTITION KEY
    # ======================================

    @staticmethod
    def build_message_key(message):

        fields = (
            "network",
            "station",
            "location",
            "channel"
        )

        values = []

        for field in fields:

            value = message.get(field)

            if not isinstance(value, str):

                raise ValueError(
                    f"Invalid key field: {field}"
                )

            if field != "location" and not value.strip():

                raise ValueError(
                    f"Empty key field: {field}"
                )

            values.append(value)

        return ".".join(values)

    # ======================================
    # SERIALIZE MESSAGE
    # ======================================

    @staticmethod
    def serialize_message(message):

        if not isinstance(message, dict):

            raise ValueError(
                "Message must be a dictionary"
            )

        if message.get("event_type") != "seismic.raw":

            raise ValueError(
                "Invalid event type"
            )

        if message.get("data_source") != "geofon":

            raise ValueError(
                "Invalid data source"
            )

        if message.get("ingestion_mode") not in (
            "live",
            "replay"
        ):

            raise ValueError(
                "Invalid ingestion mode"
            )

        event_id = message.get("event_id")

        if (
            not isinstance(event_id, str)
            or not event_id.strip()
        ):

            raise ValueError(
                "Invalid Event ID"
            )

        message_key = (
            GEOFONKafkaPublisher.build_message_key(
                message
            )
        )

        key_bytes = message_key.encode("utf-8")

        value_bytes = json.dumps(
            message,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":")
        ).encode("utf-8")

        return key_bytes, value_bytes

    # ======================================
    # PUBLISH MESSAGE
    # ======================================

    def publish(self, message):

        if self.closed:

            raise RuntimeError(
                "Publisher is already closed"
            )

        if self.faulted:

            raise RuntimeError(
                "Publisher is in a failed state"
            )

        if self.producer is None:

            raise RuntimeError(
                "Publisher is not connected"
            )

        self.attempted_messages += 1

        start_time = time.perf_counter()

        try:

            key_bytes, value_bytes = (
                self.serialize_message(message)
            )

        except Exception:

            self.failed_messages += 1

            raise

        try:

            future = self.producer.send(
                self.topic,
                key=key_bytes,
                value=value_bytes
            )

            metadata = future.get(
                timeout=self.ack_timeout
            )

        except BaseException as error:

            self.failed_messages += 1

            # Delivery status may be uncertain.
            # Stop further publishing in this session.

            self.faulted = True

            print(
                f"PUBLISH FAILED | "
                f"{message.get('event_id', 'unknown')} | "
                f"{error}"
            )

            raise

        ack_time_ms = (
            time.perf_counter() - start_time
        ) * 1000

        self.successful_messages += 1

        self.total_ack_time_ms += ack_time_ms

        self.max_ack_time_ms = max(
            self.max_ack_time_ms,
            ack_time_ms
        )

        partition = metadata.partition

        offset = metadata.offset

        self.partition_counts[partition] = (
            self.partition_counts.get(
                partition,
                0
            ) + 1
        )

        self.last_offsets[partition] = offset

        print(
            f"ACK | {message['event_id']} | "
            f"Partition: {partition} | "
            f"Offset: {offset} | "
            f"ACK time: {ack_time_ms:.3f} ms"
        )

        return {

            "event_id": message["event_id"],

            "topic": metadata.topic,

            "partition": partition,

            "offset": offset,

            "ack_time_ms": ack_time_ms
        }

    # ======================================
    # STATISTICS
    # ======================================

    def get_statistics(self):

        average_ack_time = 0.0

        if self.successful_messages > 0:

            average_ack_time = (
                self.total_ack_time_ms
                / self.successful_messages
            )

        return {

            "topic": self.topic,

            "attempted_messages":
                self.attempted_messages,

            "successful_messages":
                self.successful_messages,

            "failed_messages":
                self.failed_messages,

            "average_ack_time_ms":
                round(average_ack_time, 4),

            "max_ack_time_ms":
                round(self.max_ack_time_ms, 4),

            "partition_distribution":
                dict(self.partition_counts),

            "last_offsets":
                dict(self.last_offsets),

            "faulted":
                self.faulted,

            "closed":
                self.closed
        }

    # ======================================
    # GRACEFUL SHUTDOWN
    # ======================================

    def close(self):

        if self.closed:

            return

        try:

            if self.producer is not None:

                try:

                    self.producer.flush(
                        timeout=70
                    )

                finally:

                    self.producer.close(
                        timeout=10
                    )

        finally:

            self.producer = None

            self.closed = True

            print("Kafka Publisher closed.")

    # ======================================
    # CONTEXT MANAGER
    # ======================================

    def __enter__(self):

        self.connect()

        return self

    def __exit__(
        self,
        exc_type,
        exc_value,
        traceback
    ):

        self.close()

        return False
