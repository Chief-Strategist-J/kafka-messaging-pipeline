import json
import logging
import time
from typing import Any, Callable, Optional

import redis
from confluent_kafka import Producer, Consumer, KafkaError, KafkaException, Message

from shared.config import RedisConfig, KafkaConfig
from shared.events import json_encode, json_decode, BaseEvent

logger = logging.getLogger(__name__)


class RedisClient:

    def __init__(self):
        pool = redis.ConnectionPool(
            host=RedisConfig.HOST,
            port=RedisConfig.PORT,
            db=RedisConfig.DB,
            decode_responses=RedisConfig.DECODE_RESPONSES,
            max_connections=50,
            socket_connect_timeout=5,
            socket_timeout=5,
            retry_on_timeout=True,
            health_check_interval=30,
        )
        self._r = redis.Redis(connection_pool=pool)
        logger.info("__init__ - REDIS_INIT - Redis client initialized: %s:%s", RedisConfig.HOST, RedisConfig.PORT)

    def is_already_processed(self, event_id: str, prefix: str = "default") -> bool:
        key = RedisConfig.Keys.IDEMPOTENCY.format(prefix=prefix, event_id=event_id)
        was_new = self._r.set(key, "1", nx=True, ex=RedisConfig.TTL.IDEMPOTENCY_KEY)
        logger.debug("is_already_processed - REDIS_QUERY - prefix=%s event_id=%s processed=%s", prefix, event_id, not was_new)
        return not was_new

    def acquire_lock(self, lock_key: str, ttl: int = 60) -> bool:
        full_key = f"lock:{lock_key}"
        result = self._r.set(full_key, "1", nx=True, ex=ttl)
        logger.debug("acquire_lock - REDIS_LOCK_ATTEMPT - key=%s success=%s", lock_key, result is True)
        return result is True

    def release_lock(self, lock_key: str) -> None:
        self._r.delete(f"lock:{lock_key}")

    def save_saga_state(self, saga_id: str, state: dict) -> None:
        key = RedisConfig.Keys.SAGA_STATE.format(saga_id=saga_id)
        pipe = self._r.pipeline()
        pipe.hset(key, mapping=state)
        pipe.expire(key, RedisConfig.TTL.SAGA_STATE)
        pipe.execute()
        logger.debug("save_saga_state - REDIS_HSET - saga_id=%s", saga_id)

    def get_saga_state(self, saga_id: str) -> Optional[dict]:
        key = RedisConfig.Keys.SAGA_STATE.format(saga_id=saga_id)
        data = self._r.hgetall(key)
        return data if data else None

    def update_saga_step(self, saga_id: str, current_step: str, state: str = "IN_PROGRESS") -> None:
        key = RedisConfig.Keys.SAGA_STATE.format(saga_id=saga_id)
        self._r.hset(key, mapping={"current_step": current_step, "state": state})
        logger.debug("update_saga_step - REDIS_HSET_UPDATE - saga_id=%s step=%s state=%s", saga_id, current_step, state)

    def cache_get(self, key: str) -> Optional[dict]:
        raw = self._r.get(key)
        return json.loads(raw) if raw else None

    def cache_set(self, key: str, value: dict, ttl: int) -> None:
        self._r.setex(key, ttl, json.dumps(value))

    def cache_invalidate(self, key: str) -> None:
        self._r.delete(key)

    def check_rate_limit(self, customer_id: str, max_per_minute: int = 100) -> bool:
        key = RedisConfig.Keys.RATE_LIMIT.format(customer_id=customer_id)
        now_ms = int(time.time() * 1000)
        window_start = now_ms - 60_000

        pipe = self._r.pipeline()
        pipe.zremrangebyscore(key, 0, window_start)
        pipe.zadd(key, {str(now_ms): now_ms})
        pipe.zcard(key)
        pipe.expire(key, 70)
        results = pipe.execute()

        current_count = results[2]
        return current_count <= max_per_minute

    @property
    def raw(self) -> redis.Redis:
        return self._r


class BookingProducer:

    def __init__(self, extra_config: dict = None):
        config = {**KafkaConfig.PRODUCER_CONFIG}
        if extra_config:
            config.update(extra_config)
        # Ensure unique client.id if not provided
        if "client.id" not in config:
            import socket
            config["client.id"] = f"{socket.gethostname()}-producer-{id(self)}"
        
        self._producer = Producer(config)
        logger.info("__init__ - KAFKA_INIT - Kafka producer initialized: %s | client.id=%s", KafkaConfig.BOOTSTRAP_SERVERS, config["client.id"])

    def publish(
        self,
        topic: str,
        event: BaseEvent,
        partition_key: Optional[str] = None,
    ) -> None:
        value = json_encode(event)
        key = partition_key.encode("utf-8") if partition_key else None

        self._producer.produce(
            topic=topic,
            value=value,
            key=key,
            headers={"trace_id": event.trace_id, "event_type": event.event_type},
            on_delivery=self._delivery_callback,
        )
        self._producer.poll(0)
        logger.debug("publish - KAFKA_PRODUCE - Produced message to topic %s", topic)

    def _delivery_callback(self, err, msg: Message) -> None:
        if err:
            logger.error(
                "Kafka delivery FAILED | topic=%s partition=%s error=%s",
                msg.topic(), msg.partition(), err
            )
        else:
            logger.info(
                "Kafka delivery OK | topic=%s partition=%s offset=%s event_id=%s",
                msg.topic(), msg.partition(), msg.offset(), 
                json_decode(msg.value()).get("event_id", "unknown") if msg.value() else "empty"
            )

    def flush(self, timeout: int = 30) -> None:
        remaining = self._producer.flush(timeout)
        if remaining > 0:
            logger.warning("Kafka flush: %d messages NOT delivered", remaining)


class BaseConsumer:

    MAX_RETRIES = 3

    def __init__(self, group_id: str, topics: list[str], redis_client: RedisClient):
        config = {
            **KafkaConfig.CONSUMER_CONFIG, 
            "group.id": group_id,
            "client.id": f"{group_id}-consumer"
        }
        self._group_id = group_id
        self._topics = topics
        self._redis = redis_client
        self._producer = BookingProducer()
        self._running = True
        
        self._wait_for_topics(topics)
        
        self._consumer.subscribe(topics, on_assign=self._on_assign, on_revoke=self._on_revoke)
        logger.info(
            "__init__ - CONSUMER_START - Consumer started | group=%s topics=%s",
            group_id, topics
        )

    def run(self) -> None:
        try:
            while self._running:
                msg = self._consumer.poll(timeout=1.0)

                if msg is None:
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    logger.error("run - KAFKA_CONSUMER_ERROR - error: %s", msg.error())
                    continue

                self._process_with_retry(msg)

        except KeyboardInterrupt:
            logger.info("Consumer shutdown requested")
        finally:
            self._consumer.commit()
            self._consumer.close()
            self._producer.flush()
            logger.info("Consumer closed cleanly")

    def _on_assign(self, consumer, partitions):
        logger.info("_on_assign - KAFKA_ASSIGNMENT - group=%s partitions=%s", self._group_id, partitions)

    def _on_revoke(self, consumer, partitions):
        logger.info("_on_revoke - KAFKA_REVOCATION - group=%s", self._group_id)

    def _wait_for_topics(self, topics: list[str], timeout: int = 60):
        logger.info("_wait_for_topics - KAFKA_INIT - Waiting for topics visibility: %s", topics)
        start_time = time.time()
        while time.time() - start_time < timeout:
            try:
                metadata = self._consumer.list_topics(timeout=5)
                found_all = True
                missing = []
                for t in topics:
                    if t not in metadata.topics:
                        found_all = False
                        missing.append(t)
                
                if found_all:
                    logger.info("_wait_for_topics - KAFKA_INIT - All topics visible: %s", topics)
                    return
                
                logger.warning("_wait_for_topics - KAFKA_INIT - Missing topics: %s. Retrying...", missing)
                time.sleep(2)
            except Exception as exc:
                logger.warning("_wait_for_topics - KAFKA_INIT - Failed to fetch metadata: %s", exc)
                time.sleep(2)
        
        logger.error("_wait_for_topics - KAFKA_INIT_FAIL - Timeout waiting for topics: %s", topics)

    def _process_with_retry(self, msg: Message) -> None:
        data = json_decode(msg.value())
        event_id = data.get("event_id", "")
        event_type = data.get("event_type", "unknown")

        logger.info("_process_with_retry - RECEIVED - topic=%s group=%s type=%s id=%s", msg.topic(), self._group_id, event_type, event_id)

        if self._redis.is_already_processed(event_id, prefix=self._group_id):
            logger.info("_process_with_retry - IDEMPOTENCY - Skipping duplicate event_id=%s (group=%s)", event_id, self._group_id)
            self._consumer.commit(message=msg, asynchronous=True)
            return

        for attempt in range(1, self.MAX_RETRIES + 1):
            try:
                self.handle(data, msg)
                self._consumer.commit(message=msg, asynchronous=True)
                return
            except Exception as exc:
                logger.warning(
                    "Processing failed | attempt=%d/%d event_id=%s error=%s",
                    attempt, self.MAX_RETRIES, event_id, exc
                )
                if attempt == self.MAX_RETRIES:
                    logger.error("_process_with_retry - RETRY_EXHAUSTED - Moving to dead-letter queue: %s", event_id)
                    self._send_to_dead_letter(msg, data, str(exc))
                    self._consumer.commit(message=msg, asynchronous=True)
                else:
                    time.sleep(0.5 * attempt)

    def _send_to_dead_letter(self, original_msg: Message, data: dict, error: str) -> None:
        from shared.events import BaseEvent, new_id, now_iso
        from dataclasses import asdict

        dlq_payload = {
            "original_topic": original_msg.topic(),
            "original_partition": original_msg.partition(),
            "original_offset": original_msg.offset(),
            "original_payload": data,
            "error_message": error,
            "failed_at": now_iso(),
        }

        class DLQEvent(BaseEvent):
            pass

        evt = DLQEvent(event_id=new_id(), event_type="DeadLetterEvent")
        from shared.events import json_encode
        import json
        value = json.dumps(dlq_payload).encode()
        self._producer._producer.produce(
            topic=KafkaConfig.Topics.DEAD_LETTER,
            value=value,
            key=(data.get("event_id", "unknown")).encode(),
        )
        self._producer._producer.poll(0)
        logger.info("_send_to_dead_letter - KAFKA_DLQ_PUBLISH - event_id=%s to topic %s", data.get("event_id"), KafkaConfig.Topics.DEAD_LETTER)

    def handle(self, data: dict, msg: Message) -> None:
        raise NotImplementedError
