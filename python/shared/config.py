import os


class KafkaConfig:
    BOOTSTRAP_SERVERS: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

    PRODUCER_CONFIG = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "acks": "all",
        "enable.idempotence": "true",
        "max.in.flight": 5,
        "compression.type": "lz4",
        "batch.size": 1_048_576,
        "linger.ms": 5,
        "queue.buffering.max.kbytes": 131_072,
        "queue.buffering.max.messages": 1_000_000,
        "retries": 5,
        "retry.backoff.ms": 200,
        "delivery.timeout.ms": 120_000,
        "socket.timeout.ms": 30_000,
    }

    SAGA_ORCHESTRATOR_GROUP = "saga-orchestrator-group"
    BOOKING_SERVICE_GROUP = "booking-service-group"
    ANALYTICS_GROUP = "booking-analytics-group"

    CONSUMER_CONFIG = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "enable.auto.commit": False,
        "fetch.min.bytes": 1,
        "fetch.wait.max.ms": 500,
        "max.partition.fetch.bytes": 1_048_576,
        "heartbeat.interval.ms": 3_000,
        "session.timeout.ms": 45_000,
        "auto.offset.reset": "earliest",
        "partition.assignment.strategy": "cooperative-sticky",
    }

    class Topics:
        BOOKING_COMMANDS = "booking-commands"
        BOOKING_EVENTS = "booking-events"
        AVAILABILITY_COMMANDS = "availability-commands"
        AVAILABILITY_EVENTS = "availability-events"
        PAYMENT_COMMANDS = "payment-commands"
        PAYMENT_EVENTS = "payment-events"
        NOTIFICATION_COMMANDS = "notification-commands"
        SAGA_STATE_EVENTS = "saga-state-events"
        COMPENSATION_COMMANDS = "compensation-commands"
        RETRY_1 = "booking-events-retry-1"
        DEAD_LETTER = "booking-events-dead-letter"
        AUDIT_LOG = "audit-log"


class RedisConfig:
    HOST: str = os.getenv("REDIS_HOST", "localhost")
    PORT: int = int(os.getenv("REDIS_PORT", "6379"))
    DB: int = 0
    DECODE_RESPONSES: bool = True

    class TTL:
        IDEMPOTENCY_KEY = 86_400
        SAGA_STATE = 3_600
        BOOKING_CACHE = 86_400
        AVAILABILITY_CACHE = 300
        SESSION = 1_800
        RATE_LIMIT_WINDOW = 60

    class Keys:
        IDEMPOTENCY = "idempotency:{prefix}:{event_id}"
        SAGA_STATE = "saga:state:{saga_id}"
        SAGA_LOCK = "saga:lock:{booking_id}"
        BOOKING_CACHE = "booking:{booking_id}"
        AVAILABILITY = "availability:{hotel_id}:{room_type}:{date}"
        RATE_LIMIT = "rate_limit:{customer_id}"


class PostgresConfig:
    DSN: str = os.getenv(
        "POSTGRES_DSN",
        "postgresql://booking_user:booking_pass@localhost:5432/booking_db"
    )
    MIN_POOL_SIZE: int = 2
    MAX_POOL_SIZE: int = 10
    COMMAND_TIMEOUT: int = 30