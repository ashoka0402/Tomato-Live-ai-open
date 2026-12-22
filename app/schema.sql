-- Applied on startup (idempotent). Postgres is the source of truth; Redis holds
-- ephemeral state (locations, queue, pub/sub) that can be rebuilt from here.

CREATE TABLE IF NOT EXISTS users (
    id            TEXT PRIMARY KEY,
    role          TEXT NOT NULL CHECK (role IN ('customer', 'restaurant', 'rider', 'admin')),
    name          TEXT NOT NULL,
    email         TEXT UNIQUE,
    password_hash TEXT,
    lat           DOUBLE PRECISION,
    lng           DOUBLE PRECISION,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS riders (
    id          TEXT PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    capacity    INT NOT NULL CHECK (capacity BETWEEN 1 AND 10),
    active_load INT NOT NULL DEFAULT 0,  -- orders assigned and not yet delivered
    reserved    INT NOT NULL DEFAULT 0,  -- slots held by pending offers
    -- Database-level guarantee: a rider can never hold more than they can carry.
    CONSTRAINT rider_capacity_guard
        CHECK (active_load >= 0 AND reserved >= 0 AND active_load + reserved <= capacity)
);

CREATE TABLE IF NOT EXISTS orders (
    id             TEXT PRIMARY KEY,
    customer_id    TEXT NOT NULL REFERENCES users(id),
    restaurant_id  TEXT NOT NULL REFERENCES users(id),
    rider_id       TEXT REFERENCES riders(id),  -- single column: one rider per order
    status         TEXT NOT NULL DEFAULT 'PLACED'
                   CHECK (status IN ('PLACED', 'ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED')),
    payment_status TEXT NOT NULL DEFAULT 'PENDING'
                   CHECK (payment_status IN ('PENDING', 'PAID', 'FAILED', 'REFUND_REQUIRED')),
    items          JSONB NOT NULL,
    total          NUMERIC(12, 2) NOT NULL CHECK (total > 0),
    pickup_lat     DOUBLE PRECISION NOT NULL,
    pickup_lng     DOUBLE PRECISION NOT NULL,
    drop_lat       DOUBLE PRECISION NOT NULL,
    drop_lng       DOUBLE PRECISION NOT NULL,
    notes          TEXT,
    promised_at    TIMESTAMPTZ NOT NULL,
    cancel_reason  TEXT,
    cancelled_by   TEXT,
    paid_at        TIMESTAMPTZ,
    accepted_at    TIMESTAMPTZ,
    ready_at       TIMESTAMPTZ,
    assigned_at    TIMESTAMPTZ,
    picked_up_at   TIMESTAMPTZ,
    delivered_at   TIMESTAMPTZ,
    cancelled_at   TIMESTAMPTZ,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- Version fences Redis tracking updates; safe migration for existing deployments.
ALTER TABLE orders ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS orders_created_at ON orders (created_at);
CREATE INDEX IF NOT EXISTS orders_by_customer ON orders (customer_id, created_at DESC);
CREATE INDEX IF NOT EXISTS orders_by_restaurant ON orders (restaurant_id, created_at DESC);
CREATE INDEX IF NOT EXISTS orders_active ON orders (status)
    WHERE status IN ('PLACED', 'ACCEPTED', 'READY', 'PICKED_UP');
CREATE INDEX IF NOT EXISTS orders_by_rider_active ON orders (rider_id)
    WHERE status IN ('READY', 'PICKED_UP');

CREATE TABLE IF NOT EXISTS idempotency_keys (
    customer_id  TEXT NOT NULL,
    key          TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    order_id     TEXT NOT NULL REFERENCES orders(id) DEFERRABLE INITIALLY DEFERRED,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (customer_id, key)
);

CREATE TABLE IF NOT EXISTS order_events (
    id         BIGSERIAL PRIMARY KEY,
    order_id   TEXT NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    type       TEXT NOT NULL,
    status     TEXT,
    actor_id   TEXT,
    data       JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS order_events_by_order ON order_events (order_id, id);

CREATE TABLE IF NOT EXISTS offers (
    id           TEXT PRIMARY KEY,
    order_id     TEXT NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    rider_id     TEXT NOT NULL REFERENCES riders(id) ON DELETE CASCADE,
    status       TEXT NOT NULL DEFAULT 'PENDING'
                 CHECK (status IN ('PENDING', 'ACCEPTED', 'REJECTED', 'EXPIRED', 'CANCELLED')),
    distance_m   INT,
    batched      BOOLEAN NOT NULL DEFAULT FALSE,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    expires_at   TIMESTAMPTZ NOT NULL,
    responded_at TIMESTAMPTZ
);
-- At most one live offer and at most one accepted offer per order, enforced by the database.
CREATE UNIQUE INDEX IF NOT EXISTS offers_one_pending_per_order ON offers (order_id) WHERE status = 'PENDING';
CREATE UNIQUE INDEX IF NOT EXISTS offers_one_accepted_per_order ON offers (order_id) WHERE status = 'ACCEPTED';
CREATE INDEX IF NOT EXISTS offers_pending_by_rider ON offers (rider_id) WHERE status = 'PENDING';
CREATE INDEX IF NOT EXISTS offers_pending_expiry ON offers (expires_at) WHERE status = 'PENDING';
CREATE INDEX IF NOT EXISTS offers_by_order ON offers (order_id);

CREATE TABLE IF NOT EXISTS payment_events (
    event_id    TEXT PRIMARY KEY,
    order_id    TEXT NOT NULL,
    type        TEXT NOT NULL,
    amount      NUMERIC(12, 2),
    payload     JSONB NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Every signature that was processed; an exact re-send of a signed request is a replay.
CREATE TABLE IF NOT EXISTS webhook_signatures (
    signature   TEXT PRIMARY KEY,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
