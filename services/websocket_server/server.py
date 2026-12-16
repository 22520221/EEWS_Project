
import asyncio
import json
import os

from datetime import datetime, timezone

from aiokafka import AIOKafkaConsumer
from websockets.asyncio.server import serve, broadcast


# ==========================================
# CONFIGURATION
# ==========================================

BOOTSTRAP_SERVERS = os.getenv(
    "BOOTSTRAP_SERVERS",
    "localhost:9092"
)

INPUT_TOPIC = os.getenv(
    "INPUT_TOPIC",
    "alerts"
)

CONSUMER_GROUP = os.getenv(
    "CONSUMER_GROUP",
    "websocket_group"
)

WS_HOST = os.getenv(
    "WS_HOST",
    "127.0.0.1"
)

WS_PORT = int(
    os.getenv("WS_PORT", "8765")
)

AUTO_OFFSET_RESET = os.getenv(
    "AUTO_OFFSET_RESET",
    "latest"
)


# ==========================================
# CONNECTED CLIENTS
# ==========================================

CLIENTS = set()


# ==========================================
# HANDLE WEBSOCKET CONNECTION
# ==========================================

async def handle_client(websocket):

    CLIENTS.add(websocket)

    print(
        f"Client connected: "
        f"{websocket.remote_address} | "
        f"Total clients: {len(CLIENTS)}"
    )

    try:

        welcome_message = {
            "event_type": "connection.status",
            "status": "CONNECTED",
            "message": "Connected to EEWS WebSocket",
            "timestamp": datetime.now(
                timezone.utc
            ).isoformat()
        }

        await websocket.send(
            json.dumps(welcome_message)
        )

        await websocket.wait_closed()

    finally:

        CLIENTS.discard(websocket)

        print(
            f"Client disconnected | "
            f"Total clients: {len(CLIENTS)}"
        )


# ==========================================
# VALIDATE ALERT
# ==========================================

def validate_alert(alert):

    if not isinstance(alert, dict):
        return False

    if alert.get("event_type") != "earthquake.alert":
        return False

    required_fields = (
        "alert_id",
        "event_id",
        "station_id",
        "timestamp",
        "alert_level"
    )

    return all(
        isinstance(alert.get(field), str)
        and alert[field].strip()
        for field in required_fields
    )


# ==========================================
# BROADCAST ALERT
# ==========================================

def broadcast_alert(alert):

    payload = json.dumps(
        alert,
        ensure_ascii=False,
        allow_nan=False
    )

    if CLIENTS:
        broadcast(CLIENTS.copy(), payload)

    print(
        f"Alert: {alert['alert_id']} | "
        f"Station: {alert['station_id']} | "
        f"Level: {alert['alert_level']} | "
        f"Source: {alert.get('data_source', 'unknown')} | "
        f"Clients: {len(CLIENTS)}"
    )


# ==========================================
# KAFKA CONSUMER
# ==========================================

async def consume_alerts(consumer):

    async for record in consumer:

        try:

            alert = json.loads(
                record.value.decode("utf-8")
            )

            if not validate_alert(alert):

                print("Invalid alert: skipped")

                await consumer.commit({
                    record.topic_partition
                    if hasattr(record, "topic_partition")
                    else make_topic_partition(record):
                    record.offset + 1
                })

                continue

            broadcast_alert(alert)

        except (ValueError, UnicodeError) as error:

            print(f"Invalid JSON alert: {error}")

        await consumer.commit({
            make_topic_partition(record):
            record.offset + 1
        })


def make_topic_partition(record):

    from aiokafka import TopicPartition

    return TopicPartition(
        record.topic,
        record.partition
    )


# ==========================================
# MAIN APPLICATION
# ==========================================

async def main():

    print("===== EEWS WEBSOCKET SERVER =====")
    print("Kafka:", BOOTSTRAP_SERVERS)
    print("Input topic:", INPUT_TOPIC)
    print("Consumer group:", CONSUMER_GROUP)
    print("Offset reset:", AUTO_OFFSET_RESET)

    consumer = AIOKafkaConsumer(
        INPUT_TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP,
        auto_offset_reset=AUTO_OFFSET_RESET,
        enable_auto_commit=False
    )

    try:

        await consumer.start()

        # Wait for Kafka partition assignment
        while not consumer.assignment():
            await asyncio.sleep(0.2)

        # Initialize consumer positions
        for partition in consumer.assignment():
            await consumer.position(partition)

        async with serve(
            handle_client,
            WS_HOST,
            WS_PORT,
            ping_interval=20,
            ping_timeout=20,
            max_size=65536,
            compression=None
        ):

            print("Kafka connection: OK")
            print(
                f"WebSocket: ws://{WS_HOST}:{WS_PORT}"
            )
            print("WEBSOCKET SERVER READY")

            await consume_alerts(consumer)

    finally:

        await consumer.stop()

        print("Kafka consumer stopped")


if __name__ == "__main__":

    try:

        asyncio.run(main())

    except KeyboardInterrupt:

        print("\nWebSocket server stopped")
