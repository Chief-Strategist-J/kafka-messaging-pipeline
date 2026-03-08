# Booking Pipeline — Docker Setup
**Stack:** Kafka · Redis · PostgreSQL · Python

End-to-end booking saga with optimized messaging, connection pooling,
idempotency, distributed locks, and dead-letter queues.

---

## Core Architecture

The system follows a **Distributed Saga (Orchestration-based)** pattern to ensure eventual consistency across decoupled services.

1.  **Booking Producer**: Simulates high-volume traffic. Generates `CreateBookingCommand` events.
2.  **Saga Orchestrator**: The central brain. Tracks saga state in PostgreSQL and Redis. It dispatches commands and listens for outcome events to move the state machine forward.
3.  **Booking Service**: (Inside Orchestrator for this demo) Responsible for the "Source of Truth" booking records.
4.  **Availability/Payment/Notification**: Mocked downstream services that represent the heterogeneous parts of the pipeline.

---

## Messaging & Reliability

### Error Handling Strategy

| Scenario | Strategy | Implementation |
|----------|----------|----------------|
| **Transient Error** | Immediate Retry | Consumer retries processing up to 3 times with exponential backoff. |
| **Persistent Failure** | Dead Letter Queue | After 3 failures, the message is moved to `booking-events-dead-letter`. |
| **Duplicate Event** | Scoped Idempotency | Redis `idempotency:{group_id}:{event_id}` check ensures each service processes an event once. |
| **Service Restart** | Manual Offset Commit | Offsets are only committed *after* the database transaction succeeds. |

### ordering & Partitioning
- **Partition Key**: `customer_id` for booking commands, `hotel_id` for availability.
- **Guarantee**: Messages for the same aggregate (e.g., same customer) are always processed in chronological order.

---

## Data Models

### Saga Instances (`saga_instances`)
Tracks the current state of every active booking flow.
- `saga_id` (UUID): Primary PK.
- `current_step`: `CREATE_BOOKING`, `RESERVE_AVAILABILITY`, `PROCESS_PAYMENT`, `SEND_NOTIFICATION`.
- `state`: `STARTED`, `IN_PROGRESS`, `COMPLETED`, `FAILED`.

### Bookings (`bookings`)
The final business record.
- `status`: `PENDING`, `CONFIRMED`, `CANCELLED`.

---

## Configuration Reference

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9093` | Kafka broker connection string. |
| `REDIS_HOST` | `redis` | Redis server hostname. |
| `POSTGRES_DSN` | `postgresql://...` | Connection string for PostgreSQL. |
| `SERVICE_NAME` | `None` | (Required) Name of the service for logging/metrics. |
| `CONSUMER_GROUP` | `None` | (Required) Kafka consumer group ID. |
| `LOG_LEVEL` | `INFO` | Logging verbosity (`DEBUG`, `INFO`, `WARNING`, `ERROR`). |

---

## Quick Start

### 1. Start all infrastructure

```bash
docker compose up -d zookeeper kafka redis postgres
```

### 2. Wait for services to be healthy (30–60 seconds)

```bash
docker compose ps        # all should show "healthy"
```

### 3. Create Kafka topics

```bash
docker compose up kafka-init
```

### 4. Start producer + consumers

```bash
docker compose up -d booking-producer saga-orchestrator
```

### 5. Watch the pipeline run

```bash
# See all service logs together
docker compose logs -f

# See only the saga orchestrator
docker compose logs -f saga-orchestrator

# See only the producer
docker compose logs -f booking-producer
```

---

## System Credentials & Dashboards

### UI Dashboards

| Tool          | URL                     | Credentials                |
|---------------|-------------------------|----------------------------|
| **Kafka UI**      | [http://localhost:8080](http://localhost:8080) | none                       |
| **Redis Insight** | [http://localhost:5540](http://localhost:5540) | none                       |
| **PgAdmin**       | [http://localhost:5050](http://localhost:5050) | `admin@booking.com` / `admin` |

### Database Credentials

| Service    | Host       | Port   | DB Name      | Username       | Password       |
|------------|------------|--------|--------------|----------------|----------------|
| **PostgreSQL** | `postgres` | `5432` | `booking_db` | `booking_user` | `booking_pass` |
| **Redis**      | `redis`    | `6379` | `0`          | none           | none           |

---

## Messaging Pipeline Flow

This diagram illustrates the successful end-to-end saga flow:

```mermaid
sequenceDiagram
    participant P as Booking Producer
    participant K as Kafka
    participant SO as Saga Orchestrator
    participant BS as Booking Service
    participant DB as PostgreSQL
    participant R as Redis

    Note over P, R: SAGA START: Create Booking
    P->>K: CreateBookingCommand (booking-commands)
    K->>SO: Consume CreateBookingCommand
    SO->>DB: INSERT saga_instances (STARTED)
    SO->>R: Save Saga State
    SO->>K: BookingCreatedEvent (booking-events)

    Note over SO, BS: STEP 1: Persist Booking
    K->>BS: Consume BookingCreatedEvent
    BS->>DB: INSERT bookings (PENDING)
    BS->>DB: INSERT outbox
    BS->>K: Ack via Outbox (booking-events)
    K->>SO: Consume BookingCreatedEvent (Step 1 Ack)

    Note over SO, K: STEP 2: Reserve Availability
    SO->>R: Update Step (RESERVE_AVAILABILITY)
    SO->>K: ReserveAvailabilityCommand (availability-commands)
    Note right of K: ... Availability Service Processes ...
    K->>SO: AvailabilityReservedEvent (Step 2 Ack)

    Note over SO, K: STEP 3: Process Payment
    SO->>R: Update Step (PROCESS_PAYMENT)
    SO->>K: ProcessPaymentCommand (payment-commands)
    Note right of K: ... Payment Service Processes ...
    K->>SO: PaymentAuthorizedEvent (Step 3 Ack)

    Note over SO, K: STEP 4: Send Notification
    SO->>R: Update Step (SEND_NOTIFICATION)
    SO->>K: SendNotificationCommand (notification-commands)
    Note right of K: ... Notification Service Processes ...
    K->>SO: NotificationSentEvent (Step 4 Ack)

    Note over SO, DB: SAGA COMPLETE
    SO->>DB: UPDATE bookings (CONFIRMED)
    SO->>DB: UPDATE saga_instances (COMPLETED)
    SO->>R: Delete Saga State
    SO->>K: SagaCompletedEvent (audit-log)
```

---

## What You Will See in the Logs

```
# Producer sends a booking command every 3 seconds:
Published CreateBookingCommand #1 | saga_id=abc... customer=11111111 room=DELUXE amount=₹9000

# Saga Orchestrator processes each step:
[SAGA START]   saga_id=abc... booking_id=xyz...
[STEP 1 SENT]  BookingCreatedEvent
[STEP 1 ACK]   BookingCreatedEvent
[STEP 2 SENT]  ReserveAvailabilityCommand
[STEP 2 ACK]   AvailabilityReservedEvent
[STEP 3 SENT]  ProcessPaymentCommand
[STEP 3 ACK]   PaymentAuthorizedEvent
[STEP 4 SENT]  SendNotificationCommand
[SAGA COMPLETE ✓] status=CONFIRMED
```

---

## Key Design Decisions Explained

### Why `acks=all` on the Producer?
With `acks=1` (leader only), if the broker leader crashes after ack but before
replicating, you lose the message. `acks=all` waits for all in-sync replicas to
confirm — zero data loss for booking events.

### Why manual offset commit?
`enable.auto.commit=true` commits the offset on a timer regardless of whether
your processing succeeded. If your service crashes mid-processing, the message
is marked "done" in Kafka but was never actually processed — **silent data loss**.
Manual commit only happens after successful DB write.

### Why idempotency check before processing?
Scenario: consumer processes message, writes to DB successfully, then crashes
before committing the offset. On restart, Kafka re-delivers the same message.
Without idempotency check → duplicate booking. With Redis `SETNX` check → skip.

### Why partition key = customer_id (producer) / hotel_id (availability)?
Kafka guarantees ordering only **within a single partition**. By routing all
events for the same customer to the same partition, we guarantee the saga steps
for one customer are always processed in order.

### Why PgBouncer in production?
Each PostgreSQL connection costs 5-10MB RAM + a process fork. With 100 pods ×
5 connections = 500 connections → 2.5-5GB overhead just for connections. PgBouncer
multiplexes all of these over 20 real connections in transaction mode.

---

---

## Edge Cases & Reliability Fixes

The pipeline has been hardened against common distributed systems pitfalls:

- **Startup Race Conditions**:
    - **Problem**: Services would crash or miss events if Kafka topics or Postgres tables weren't metadata-ready immediately.
    - **Fix**: Implemented a **Topic Readiness Guard** in `BaseConsumer` that waits for topic visibility before joining group. Added a `_wait_for_tables` loop to the Orchestrator.
- **Consumer Group Idempotency Conflicts**:
    - **Problem**: Different groups (Orchestrator vs. Service) used the same Redis key, causing one to block the other's processing.
    - **Fix**: Scoped idempotency keys with `group_id` (`idempotency:{group}:{event_id}`).
- **Distributed Sequence Conflicts**:
    - **Problem**: Foreign keys between saga state and business records caused deadlocks or insert failures during concurrent creation.
    - **Fix**: Decoupled state persistence from record persistence using eventual consistency.
- **Kafka Client Collisions**:
    - **Problem**: librdkafka requires unique `client.id` for each producer/consumer in a shared network.
    - **Fix**: Automated unique ID generation using `socket.gethostname()` and thread hashing.
- **Single-Node Transaction Stability**:
    - **Problem**: Kafka transactions hanging due to missing replicas on single-node dev environments.
    - **Fix**: Configured `OFFSETS_TOPIC_REPLICATION_FACTOR` and `MIN_INSYNC_REPLICAS` to `1` for development stability.

---

## Useful Commands

```bash
# Stop everything and clean up volumes
docker compose down -v

# Rebuild Python images after code changes
docker compose build booking-producer saga-orchestrator
docker compose up -d booking-producer saga-orchestrator

# Connect to Kafka CLI inside broker
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic booking-events \
  --from-beginning

# Connect to PostgreSQL
docker exec -it postgres psql -U booking_user -d booking_db

# Check saga instances
docker exec -it postgres psql -U booking_user -d booking_db \
  -c "SELECT saga_id, current_step, state, created_at FROM saga_instances ORDER BY created_at DESC LIMIT 10;"

# Check confirmed bookings
docker exec -it postgres psql -U booking_user -d booking_db \
  -c "SELECT booking_id, status, total_amount, created_at FROM bookings ORDER BY created_at DESC LIMIT 10;"

# Check Redis keys
docker exec -it redis redis-cli keys "*"

# Check consumer lag (how far behind are consumers)
docker exec -it kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe --group saga-orchestrator-group
```

---

## Production Checklist

Before going to production, change these in `docker-compose.yml`:

- [ ] **High Availability**: Increase `KAFKA_DEFAULT_REPLICATION_FACTOR` to `3` (requires 3 brokers).
- [ ] **Durability**: Set `KAFKA_MIN_INSYNC_REPLICAS` to `2` to prevent data loss on broker failure.
- [ ] **Ordering**: Set `max.in.flight.requests.per.connection` to `5` to prevent out-of-order retries.
- [ ] **Monitoring**: Add Prometheus + Grafana and alert on `booking-events-dead-letter` topic depth.
- [ ] **Storage**: Configure Postgres WAL archiving and point-in-time-recovery (PITR).
- [ ] **Topology**: Remove `KAFKA_AUTO_CREATE_TOPICS_ENABLE` and create topics via CI/CD.
- [ ] **Security**: Enable TLS (SSL) for all Kafka listeners and SASL authentication.
- [ ] **State**: Set Redis `maxmemory` to 70% of available RAM and use `volatile-lru` policy.
