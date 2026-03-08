import logging
import os
import sys
import time
import threading
import psycopg2
import psycopg2.extras
import psycopg2.extensions

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from confluent_kafka import Message

from shared.clients import BaseConsumer, BookingProducer, RedisClient
from shared.config import KafkaConfig, PostgresConfig, RedisConfig
from shared.events import (
    ReserveAvailabilityCommand, ProcessPaymentCommand,
    SendNotificationCommand, CompensateBookingCommand,
    BookingCreatedEvent, SagaCompletedEvent, SagaFailedEvent,
    json_decode, new_id, now_iso,
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger("saga-orchestrator")


def connect_db(autocommit=False):
    for attempt in range(10):
        try:
            conn = psycopg2.connect(
                PostgresConfig.DSN,
                cursor_factory=psycopg2.extras.RealDictCursor,
            )
            conn.autocommit = autocommit
            logger.info("connect_db - DB_CONNECT_SUCCESS - Successfully connected to PostgreSQL")
            return conn
        except Exception as exc:
            logger.warning("connect_db - DB_CONNECT_ATTEMPT_FAIL - Attempt %d/10: %s", attempt + 1, exc)
            time.sleep(3)
    logger.error("connect_db - DB_CONNECT_FATAL - Cannot connect to PostgreSQL after 10 attempts")
    raise RuntimeError("Cannot connect to PostgreSQL after 10 attempts")


def safe_db(conn):
    try:
        if conn.closed:
            logger.info("safe_db - DB_CONNECTION_CLOSED - Connection is closed, reconnecting...")
            raise psycopg2.OperationalError("closed")
        if conn.status == psycopg2.extensions.STATUS_IN_TRANSACTION:
            logger.info("safe_db - DB_TRANSACTION_ROLLBACK - Connection in transaction, rolling back...")
            conn.rollback()
        return conn
    except Exception as exc:
        logger.warning("safe_db - DB_CONNECTION_LOST - Connection lost or error: %s. Reconnecting...", exc)
        return connect_db()


class SagaOrchestrator(BaseConsumer):

    SUBSCRIBE_TOPICS = [
        KafkaConfig.Topics.BOOKING_COMMANDS,
        KafkaConfig.Topics.BOOKING_EVENTS,
        KafkaConfig.Topics.AVAILABILITY_EVENTS,
        KafkaConfig.Topics.PAYMENT_EVENTS,
        KafkaConfig.Topics.NOTIFICATION_COMMANDS,
    ]

    def __init__(self):
        redis_client = RedisClient()
        super().__init__(
            group_id=KafkaConfig.SAGA_ORCHESTRATOR_GROUP,
            topics=self.SUBSCRIBE_TOPICS,
            redis_client=redis_client,
        )
        self._producer = BookingProducer()
        self._db = connect_db()
        self._wait_for_tables()
        logger.info("Saga Orchestrator ready")

    def _wait_for_tables(self):
        required_tables = ["saga_instances", "saga_log", "bookings", "outbox"]
        logger.info("_wait_for_tables - DB_INIT - Verifying database tables: %s", required_tables)
        
        # Use a temporary autocommit connection for verification
        for attempt in range(30):
            verify_conn = None
            try:
                verify_conn = psycopg2.connect(PostgresConfig.DSN)
                verify_conn.autocommit = True
                with verify_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                    cur.execute(
                        "SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname = 'public' AND tablename IN %s",
                        (tuple(required_tables),)
                    )
                    found_tables = [row["tablename"] for row in cur.fetchall()]
                    if len(found_tables) == len(required_tables):
                        logger.info("_wait_for_tables - DB_INIT - All required tables verified: %s", found_tables)
                        return
                    logger.warning(
                        "_wait_for_tables - DB_INIT - Only %d/%d tables found (Found: %s), retrying...",
                        len(found_tables), len(required_tables), found_tables
                    )
            except Exception as exc:
                logger.warning("_wait_for_tables - DB_INIT - Attempt %d/30 failed: %s", attempt + 1, exc)
            finally:
                if verify_conn:
                    verify_conn.close()
            time.sleep(3)
        raise RuntimeError("Database tables not ready after 30 attempts")

    def handle(self, data: dict, msg: Message) -> None:
        dispatch = {
            "CreateBookingCommand":      self._on_create_booking_command,
            "BookingCreatedEvent":       self._on_booking_created,
            "AvailabilityReservedEvent": self._on_availability_reserved,
            "PaymentAuthorizedEvent":    self._on_payment_authorized,
            "NotificationSentEvent":     self._on_notification_sent,
        }
        handler = dispatch.get(data.get("event_type", ""))
        if handler:
            logger.info("handle - DISPATCH - saga_id=%s type=%s handler=%s", data.get("saga_id"), data.get("event_type"), handler.__name__)
            handler(data)
        else:
            logger.warning("handle - UNKNOWN_EVENT - saga_id=%s type=%s", data.get("saga_id"), data.get("event_type"))

    def _on_create_booking_command(self, data: dict) -> None:
        saga_id = data["saga_id"]
        booking_id = new_id()
        logger.info("_on_create_booking_command - SAGA_START - saga_id=%s booking_id=%s", saga_id, booking_id)

        lock_key = f"booking:{data['idempotency_key']}"
        if not self._redis.acquire_lock(lock_key, ttl=120):
            logger.warning("_on_create_booking_command - IDEMPOTENCY - Duplicate saga request, skipping: %s", lock_key)
            return

        self._db = safe_db(self._db)
        with self._db.cursor() as cur:
            try:
                cur.execute(
                    """
                    INSERT INTO saga_instances (saga_id, saga_type, booking_id, current_step, state, payload)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    (saga_id, "BookingCreationSaga", booking_id,
                     "CREATE_BOOKING", "STARTED", psycopg2.extras.Json(data))
                )
                self._db.commit()
                logger.info("_on_create_booking_command - DB_SAGA_INSERT_SUCCESS - Persisted initial saga state")
            except Exception as exc:
                self._db.rollback()
                logger.error("_on_create_booking_command - DB_SAGA_INSERT_FAIL - Failed to insert saga instance: %s", exc)
                raise

        saga_state = {
            "saga_id": saga_id,
            "booking_id": booking_id,
            "current_step": "CREATE_BOOKING",
            "state": "IN_PROGRESS",
            "customer_id": data["customer_id"],
            "hotel_id": data["hotel_id"],
            "room_type": data["room_type"],
            "checkin_date": data["checkin_date"],
            "checkout_date": data["checkout_date"],
            "total_amount": str(data["total_amount"]),
            "started_at": now_iso(),
        }
        self._redis.save_saga_state(saga_id, saga_state)
        logger.info("_on_create_booking_command - REDIS_SAGA_STATE_SAVE - saga_id=%s state saved", saga_id)

        event = BookingCreatedEvent(
            event_id=new_id(),
            saga_id=saga_id,
            booking_id=booking_id,
            customer_id=data["customer_id"],
            hotel_id=data["hotel_id"],
            room_type=data["room_type"],
            checkin_date=data["checkin_date"],
            checkout_date=data["checkout_date"],
            total_amount=data["total_amount"],
            trace_id=data.get("trace_id", new_id()),
        )
        self._producer.publish(KafkaConfig.Topics.BOOKING_EVENTS, event, booking_id)
        logger.info("_on_create_booking_command - KAFKA_PUBLISH - [STEP 1 SENT] BookingCreatedEvent saga_id=%s booking_id=%s", saga_id, booking_id)

    def _on_booking_created(self, data: dict) -> None:
        saga_id = data.get("saga_id")
        booking_id = data.get("booking_id")
        if not saga_id or not booking_id:
            logger.error("_on_booking_created - DATA_VALIDATION_FAIL - Missing saga_id or booking_id in data: %s", data)
            return

        logger.info("_on_booking_created - STEP_1_ACK - RECEIVED saga_id=%s booking_id=%s", saga_id, booking_id)

        try:
            self._redis.update_saga_step(saga_id, "RESERVE_AVAILABILITY")
            logger.info("_on_booking_created - REDIS_UPDATE_SUCCESS - saga_id=%s step=RESERVE_AVAILABILITY", saga_id)
            self._update_saga_db(saga_id, "RESERVE_AVAILABILITY", "IN_PROGRESS")
        except Exception as exc:
            logger.error("_on_booking_created - STATE_UPDATE_FAIL - saga_id=%s error: %s", saga_id, exc)
            return

        cmd = ReserveAvailabilityCommand(
            saga_id=saga_id,
            booking_id=booking_id,
            hotel_id=data.get("hotel_id", ""),
            room_type=data.get("room_type", ""),
            checkin_date=data.get("checkin_date", ""),
            checkout_date=data.get("checkout_date", ""),
            trace_id=data.get("trace_id", new_id()),
        )
        self._producer.publish(KafkaConfig.Topics.AVAILABILITY_COMMANDS, cmd, data.get("hotel_id", ""))
        logger.info("_on_booking_created - KAFKA_PUBLISH - [STEP 2 SENT] ReserveAvailabilityCommand saga_id=%s", saga_id)

    def _on_availability_reserved(self, data: dict) -> None:
        saga_id = data.get("saga_id")
        booking_id = data.get("booking_id")
        if not saga_id or not booking_id:
            logger.error("_on_availability_reserved - DATA_VALIDATION_FAIL - Missing saga_id or booking_id in data: %s", data)
            return

        if not data.get("success", True):
            logger.error("_on_availability_reserved - STEP_2_FAIL - saga_id=%s reason=%s", saga_id, data.get("reason"))
            self._compensate(saga_id, booking_id, "RESERVE_AVAILABILITY", data.get("reason", "No availability"))
            return

        logger.info("_on_availability_reserved - STEP_2_ACK - saga_id=%s", saga_id)
        
        saga_state = self._redis.get_saga_state(saga_id)
        if not saga_state:
            logger.error("_on_availability_reserved - SAGA_STATE_NOT_FOUND - saga_id=%s", saga_id)
            return

        try:
            self._redis.update_saga_step(saga_id, "PROCESS_PAYMENT")
            self._update_saga_db(saga_id, "PROCESS_PAYMENT", "IN_PROGRESS")
            logger.info("_on_availability_reserved - STATE_UPDATE_SUCCESS - saga_id=%s step=PROCESS_PAYMENT", saga_id)
        except Exception as exc:
            logger.error("_on_availability_reserved - STATE_UPDATE_FAIL - saga_id=%s error: %s", saga_id, exc)
            return

        cmd = ProcessPaymentCommand(
            saga_id=saga_id,
            booking_id=booking_id,
            customer_id=saga_state.get("customer_id", "") if saga_state else "",
            amount=float(saga_state.get("total_amount", 0)) if saga_state else 0,
            currency="INR",
            idempotency_key=f"payment-{booking_id}",
            trace_id=data.get("trace_id", new_id()),
        )
        self._producer.publish(KafkaConfig.Topics.PAYMENT_COMMANDS, cmd, booking_id)
        logger.info("_on_availability_reserved - KAFKA_PUBLISH - [STEP 3 SENT] ProcessPaymentCommand saga_id=%s amount=%.0f", saga_id, cmd.amount)

    def _on_payment_authorized(self, data: dict) -> None:
        saga_id = data.get("saga_id")
        booking_id = data.get("booking_id")
        if not saga_id or not booking_id:
            logger.error("_on_payment_authorized - DATA_VALIDATION_FAIL - Missing saga_id or booking_id in data: %s", data)
            return

        if not data.get("success", True):
            logger.error("_on_payment_authorized - STEP_3_FAIL - saga_id=%s reason=%s", saga_id, data.get("reason"))
            self._compensate(saga_id, booking_id, "PROCESS_PAYMENT", data.get("reason", "Payment failed"))
            return

        logger.info("_on_payment_authorized - STEP_3_ACK - saga_id=%s gateway_ref=%s", saga_id, data.get("gateway_ref"))
        
        saga_state = self._redis.get_saga_state(saga_id)
        if not saga_state:
            logger.error("_on_payment_authorized - SAGA_STATE_NOT_FOUND - saga_id=%s", saga_id)
            return

        try:
            self._redis.update_saga_step(saga_id, "SEND_NOTIFICATION")
            logger.info("_on_payment_authorized - STATE_UPDATE_SUCCESS - saga_id=%s step=SEND_NOTIFICATION", saga_id)
        except Exception as exc:
            logger.error("_on_payment_authorized - STATE_UPDATE_FAIL - saga_id=%s error: %s", saga_id, exc)
            return

        cmd = SendNotificationCommand(
            saga_id=saga_id,
            booking_id=booking_id,
            customer_id=saga_state.get("customer_id", "") if saga_state else "",
            channel="EMAIL",
            trace_id=data.get("trace_id", new_id()),
        )
        self._producer.publish(KafkaConfig.Topics.NOTIFICATION_COMMANDS, cmd, booking_id)
        logger.info("_on_payment_authorized - KAFKA_PUBLISH - [STEP 4 SENT] SendNotificationCommand saga_id=%s", saga_id)

    def _on_notification_sent(self, data: dict) -> None:
        saga_id = data.get("saga_id")
        booking_id = data.get("booking_id")
        if not saga_id or not booking_id:
            logger.error("_on_notification_sent - DATA_VALIDATION_FAIL - Missing saga_id or booking_id in data: %s", data)
            return

        logger.info("_on_notification_sent - STEP_4_ACK - saga_id=%s", saga_id)

        try:
            self._update_saga_db(saga_id, "DONE", "COMPLETED")
            logger.info("_on_notification_sent - DB_SAGA_COMPLETE - saga_id=%s", saga_id)
        except Exception as exc:
            logger.error("_on_notification_sent - DB_SAGA_UPDATE_FAIL - saga_id=%s error: %s", saga_id, exc)

        self._db = safe_db(self._db)
        with self._db.cursor() as cur:
            try:
                cur.execute(
                    "UPDATE bookings SET status = 'CONFIRMED', updated_at = NOW() WHERE booking_id = %s",
                    (booking_id,)
                )
                self._db.commit()
                logger.info("_on_notification_sent - DB_BOOKING_CONFIRM_SUCCESS - booking_id=%s", booking_id)
            except Exception as exc:
                self._db.rollback()
                logger.error("_on_notification_sent - DB_BOOKING_CONFIRM_FAIL - booking_id=%s error: %s", booking_id, exc)

        completed = SagaCompletedEvent(
            saga_id=saga_id,
            booking_id=booking_id,
            final_state="COMPLETED",
            trace_id=data.get("trace_id", new_id()),
        )
        self._producer.publish(KafkaConfig.Topics.AUDIT_LOG, completed, saga_id)
        self._redis.raw.delete(RedisConfig.Keys.SAGA_STATE.format(saga_id=saga_id))
        logger.info("_on_notification_sent - COMPLETED - [SAGA COMPLETE] saga_id=%s booking_id=%s status=CONFIRMED", saga_id, booking_id)

    def _compensate(self, saga_id: str, booking_id: str, failed_step: str, reason: str) -> None:
        logger.warning("_compensate - COMPENSATING - saga_id=%s step=%s reason=%s", saga_id, failed_step, reason)
        
        try:
            self._redis.update_saga_step(saga_id, "COMPENSATING", "COMPENSATING")
            self._update_saga_db(saga_id, "COMPENSATING", "COMPENSATING")
            logger.info("_compensate - STATE_COMPENSATING_SUCCESS - saga_id=%s", saga_id)
        except Exception as exc:
            logger.error("_compensate - STATE_COMPENSATING_FAIL - saga_id=%s error: %s", saga_id, exc)

        cmd = CompensateBookingCommand(
            saga_id=saga_id,
            booking_id=booking_id,
            reason=reason,
            failed_step=failed_step,
            trace_id=new_id(),
        )
        self._producer.publish(KafkaConfig.Topics.COMPENSATION_COMMANDS, cmd, booking_id)
        logger.info("_compensate - KAFKA_PUBLISH_COMPENSATION - saga_id=%s cmd=%s", saga_id, cmd.__class__.__name__)

        failed = SagaFailedEvent(
            saga_id=saga_id,
            booking_id=booking_id,
            failed_step=failed_step,
            reason=reason,
        )
        self._producer.publish(KafkaConfig.Topics.AUDIT_LOG, failed, saga_id)
        logger.info("_compensate - KAFKA_PUBLISH_FAILED_EVENT - saga_id=%s", saga_id)

    def _update_saga_db(self, saga_id: str, step: str, state: str) -> None:
        self._db = safe_db(self._db)
        with self._db.cursor() as cur:
            cur.execute(
                """
                UPDATE saga_instances
                SET current_step = %s, state = %s, updated_at = NOW()
                WHERE saga_id = %s
                """,
                (step, state, saga_id)
            )
            self._db.commit()
            logger.info("_update_saga_db - DB_UPDATE - Updated saga_id=%s to step=%s state=%s", saga_id, step, state)


class BookingServiceConsumer(BaseConsumer):

    def __init__(self):
        redis_client = RedisClient()
        super().__init__(
            group_id=KafkaConfig.BOOKING_SERVICE_GROUP,
            topics=[KafkaConfig.Topics.BOOKING_EVENTS],
            redis_client=redis_client,
        )
        self._db = connect_db()
        logger.info("BookingService consumer ready")

    def handle(self, data: dict, msg: Message) -> None:
        if data.get("event_type") != "BookingCreatedEvent":
            return

        booking_id = data["booking_id"]
        logger.info("handle - BOOKING_PERSIST_START - [BOOKING SERVICE] Persisting booking_id=%s", booking_id)

        self._db = safe_db(self._db)
        with self._db.cursor() as cur:
            cur.execute(
                """
                INSERT INTO bookings
                    (booking_id, customer_id, hotel_id, room_type,
                     checkin_date, checkout_date, total_amount, status)
                VALUES (%s, %s, %s, %s, %s, %s, %s, 'PENDING')
                ON CONFLICT (booking_id) DO NOTHING
                """,
                (
                    booking_id, data["customer_id"], data["hotel_id"],
                    data["room_type"], data["checkin_date"],
                    data["checkout_date"], data["total_amount"],
                )
            )
            cur.execute(
                """
                INSERT INTO outbox
                    (aggregate_type, aggregate_id, event_type, kafka_topic, partition_key, payload)
                VALUES ('Booking', %s, 'BookingCreatedEvent', 'booking-events', %s, %s)
                ON CONFLICT DO NOTHING
                """,
                (booking_id, booking_id, psycopg2.extras.Json(data))
            )
            self._db.commit()

        logger.info("handle - BOOKING_PERSIST_COMPLETE - [BOOKING SERVICE] Booking persisted booking_id=%s", booking_id)


def main():
    logger.info("Starting all consumers...")

    orchestrator = SagaOrchestrator()
    booking_service = BookingServiceConsumer()

    t1 = threading.Thread(target=orchestrator.run, daemon=True, name="saga-orchestrator")
    t2 = threading.Thread(target=booking_service.run, daemon=True, name="booking-service")

    t1.start()
    t2.start()

    try:
        t1.join()
        t2.join()
    except KeyboardInterrupt:
        logger.info("Shutdown signal received")


if __name__ == "__main__":
    main()