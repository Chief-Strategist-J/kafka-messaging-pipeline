import logging
import random
import time
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from shared.clients import BookingProducer, RedisClient
from shared.config import KafkaConfig
from shared.events import CreateBookingCommand, new_id

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger("booking-producer")

CUSTOMERS = [
    "11111111-0000-0000-0000-000000000001",
    "11111111-0000-0000-0000-000000000002",
]
HOTELS = [
    "22222222-0000-0000-0000-000000000001",
    "22222222-0000-0000-0000-000000000002",
]
ROOM_TYPES = ["DELUXE", "SUITE"]
PRICES = {"DELUXE": 4500.0, "SUITE": 9000.0}


def make_booking_command() -> CreateBookingCommand:
    room_type = random.choice(ROOM_TYPES)
    checkin = "2025-06-15"
    checkout = "2025-06-17"
    return CreateBookingCommand(
        saga_id=new_id(),
        customer_id=random.choice(CUSTOMERS),
        hotel_id=random.choice(HOTELS),
        room_type=room_type,
        checkin_date=checkin,
        checkout_date=checkout,
        total_amount=PRICES[room_type] * 2,
        idempotency_key=new_id(),
        trace_id=new_id(),
    )


def main():
    logger.info("Booking producer starting up...")

    producer = None
    redis_client = None

    for attempt in range(10):
        try:
            redis_client = RedisClient()
            redis_client.raw.ping()
            producer = BookingProducer()
            logger.info("main - STARTUP_SUCCESS - Connected to Redis and Kafka successfully")
            break
        except Exception as exc:
            logger.warning("main - STARTUP_ATTEMPT_FAIL - Attempt %d/10 failed: %s. Retrying in 5s...", attempt + 1, exc)
            time.sleep(5)

    if not producer:
        logger.error("Could not connect after 10 attempts. Exiting.")
        sys.exit(1)

    logger.info("Sending booking commands every 3 seconds. Press Ctrl+C to stop.")
    sent = 0

    try:
        while True:
            cmd = make_booking_command()

            if not redis_client.check_rate_limit(cmd.customer_id, max_per_minute=100):
                logger.warning("main - RATE_LIMIT_EXCEEDED - Rate limited for customer %s", cmd.customer_id)
                time.sleep(1)
                continue

            producer.publish(
                topic=KafkaConfig.Topics.BOOKING_COMMANDS,
                event=cmd,
                partition_key=cmd.customer_id,
            )

            sent += 1
            logger.info(
                "main - KAFKA_PUBLISH - Published CreateBookingCommand #%d | saga_id=%s customer=%s hotel=%s room=%s amount=₹%.0f",
                sent, cmd.saga_id, cmd.customer_id[:8], cmd.hotel_id[:8],
                cmd.room_type, cmd.total_amount,
            )

            time.sleep(3)

    except KeyboardInterrupt:
        logger.info("Shutting down producer...")
    finally:
        producer.flush()
        logger.info("Producer shut down cleanly. Total sent: %d", sent)


if __name__ == "__main__":
    main()
