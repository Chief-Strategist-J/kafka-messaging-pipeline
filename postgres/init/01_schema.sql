CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pg_stat_statements";

CREATE TABLE IF NOT EXISTS customers (
    customer_id     UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    email           TEXT NOT NULL UNIQUE,
    full_name       TEXT NOT NULL,
    phone           TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS hotels (
    hotel_id        UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    name            TEXT NOT NULL,
    city            TEXT NOT NULL,
    country         TEXT NOT NULL DEFAULT 'IN',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS availability (
    availability_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    hotel_id        UUID NOT NULL REFERENCES hotels(hotel_id),
    room_type       TEXT NOT NULL,
    date            DATE NOT NULL,
    total_rooms     INT NOT NULL DEFAULT 10,
    reserved_rooms  INT NOT NULL DEFAULT 0,
    price_inr       NUMERIC(10,2) NOT NULL,
    version         INT NOT NULL DEFAULT 0,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_hotel_room_date UNIQUE (hotel_id, room_type, date),
    CONSTRAINT chk_reserved CHECK (reserved_rooms >= 0 AND reserved_rooms <= total_rooms)
);

CREATE TABLE IF NOT EXISTS bookings (
    booking_id      UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    customer_id     UUID NOT NULL REFERENCES customers(customer_id),
    hotel_id        UUID NOT NULL REFERENCES hotels(hotel_id),
    room_type       TEXT NOT NULL,
    checkin_date    DATE NOT NULL,
    checkout_date   DATE NOT NULL,
    total_amount    NUMERIC(12,2) NOT NULL,
    currency        TEXT NOT NULL DEFAULT 'INR',
    status          TEXT NOT NULL DEFAULT 'PENDING'
                        CHECK (status IN ('PENDING','CONFIRMED','CANCELLED','COMPENSATED')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS payments (
    payment_id      UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    booking_id      UUID NOT NULL REFERENCES bookings(booking_id),
    amount          NUMERIC(12,2) NOT NULL,
    currency        TEXT NOT NULL DEFAULT 'INR',
    gateway         TEXT NOT NULL DEFAULT 'stripe',
    gateway_ref     TEXT,
    status          TEXT NOT NULL DEFAULT 'PENDING'
                        CHECK (status IN ('PENDING','AUTHORIZED','CAPTURED','REFUNDED','FAILED')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS notifications (
    notification_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    booking_id      UUID NOT NULL REFERENCES bookings(booking_id),
    channel         TEXT NOT NULL CHECK (channel IN ('EMAIL','SMS','PUSH')),
    status          TEXT NOT NULL DEFAULT 'PENDING'
                        CHECK (status IN ('PENDING','SENT','FAILED')),
    sent_at         TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS loyalty_accounts (
    loyalty_id      UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    customer_id     UUID NOT NULL UNIQUE REFERENCES customers(customer_id),
    points          INT NOT NULL DEFAULT 0,
    tier            TEXT NOT NULL DEFAULT 'BRONZE'
                        CHECK (tier IN ('BRONZE','SILVER','GOLD','PLATINUM')),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS saga_instances (
    saga_id         UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    saga_type       TEXT NOT NULL,
    booking_id      UUID,
    current_step    TEXT NOT NULL,
    state           TEXT NOT NULL DEFAULT 'STARTED'
                        CHECK (state IN ('STARTED','IN_PROGRESS','COMPLETED','COMPENSATING','COMPENSATED','FAILED')),
    payload         JSONB,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at    TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS saga_log (
    log_id          UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    saga_id         UUID NOT NULL REFERENCES saga_instances(saga_id),
    step_name       TEXT NOT NULL,
    step_status     TEXT NOT NULL CHECK (step_status IN ('STARTED','COMPLETED','FAILED','COMPENSATED')),
    attempt         INT NOT NULL DEFAULT 1,
    error_message   TEXT,
    payload         JSONB,
    executed_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS outbox (
    event_id        UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    aggregate_type  TEXT NOT NULL,
    aggregate_id    UUID NOT NULL,
    event_type      TEXT NOT NULL,
    kafka_topic     TEXT NOT NULL,
    partition_key   TEXT NOT NULL,
    payload         JSONB NOT NULL,
    status          TEXT NOT NULL DEFAULT 'PENDING'
                        CHECK (status IN ('PENDING','PUBLISHED','FAILED')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at    TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS audit_log (
    audit_id        UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    entity_type     TEXT NOT NULL,
    entity_id       UUID NOT NULL,
    action          TEXT NOT NULL,
    actor           TEXT,
    old_data        JSONB,
    new_data        JSONB,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_bookings_customer_id  ON bookings(customer_id);
CREATE INDEX IF NOT EXISTS idx_bookings_hotel_id     ON bookings(hotel_id);
CREATE INDEX IF NOT EXISTS idx_bookings_status       ON bookings(status) WHERE status = 'PENDING';
CREATE INDEX IF NOT EXISTS idx_bookings_created_at   ON bookings(created_at DESC);

CREATE INDEX IF NOT EXISTS idx_availability_hotel_date ON availability(hotel_id, date);

CREATE INDEX IF NOT EXISTS idx_payments_booking_id  ON payments(booking_id);

CREATE INDEX IF NOT EXISTS idx_saga_instances_booking ON saga_instances(booking_id);
CREATE INDEX IF NOT EXISTS idx_saga_log_saga_id        ON saga_log(saga_id);

CREATE INDEX IF NOT EXISTS idx_outbox_pending ON outbox(created_at ASC) WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_audit_entity ON audit_log(entity_type, entity_id);

INSERT INTO customers (customer_id, email, full_name, phone) VALUES
  ('11111111-0000-0000-0000-000000000001', 'alice@example.com', 'Alice Sharma', '+91-9000000001'),
  ('11111111-0000-0000-0000-000000000002', 'bob@example.com',   'Bob Patel',    '+91-9000000002')
ON CONFLICT DO NOTHING;

INSERT INTO hotels (hotel_id, name, city, country) VALUES
  ('22222222-0000-0000-0000-000000000001', 'Grand Bengaluru Hotel', 'Bengaluru', 'IN'),
  ('22222222-0000-0000-0000-000000000002', 'Mumbai Harbour Inn',    'Mumbai',    'IN')
ON CONFLICT DO NOTHING;

INSERT INTO availability (hotel_id, room_type, date, total_rooms, reserved_rooms, price_inr) VALUES
  ('22222222-0000-0000-0000-000000000001', 'DELUXE',  CURRENT_DATE + 1, 10, 0, 4500.00),
  ('22222222-0000-0000-0000-000000000001', 'SUITE',   CURRENT_DATE + 1, 5,  0, 9000.00),
  ('22222222-0000-0000-0000-000000000002', 'DELUXE',  CURRENT_DATE + 1, 8,  0, 5500.00)
ON CONFLICT DO NOTHING;

INSERT INTO loyalty_accounts (customer_id, points, tier) VALUES
  ('11111111-0000-0000-0000-000000000001', 500,  'SILVER'),
  ('11111111-0000-0000-0000-000000000002', 100,  'BRONZE')
ON CONFLICT DO NOTHING;
