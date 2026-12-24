CREATE TABLE outbox_events (
    event_id       UUID PRIMARY KEY,
    aggregate_type VARCHAR(100) NOT NULL, -- routes to topic oms.<aggregate_type>.events
    aggregate_id   VARCHAR(201) NOT NULL, -- Kafka partition key; stock events use sku:center_id
    event_type     VARCHAR(100) NOT NULL,
    event_version  INTEGER      NOT NULL,
    payload        JSONB        NOT NULL, -- the complete event envelope
    headers        JSONB,
    occurred_at    TIMESTAMPTZ  NOT NULL,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX idx_outbox_created ON outbox_events (created_at);

CREATE TABLE processed_events (
    event_id      UUID PRIMARY KEY,
    consumer_name VARCHAR(150) NOT NULL,
    event_type    VARCHAR(100) NOT NULL,
    processed_at  TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX idx_processed_events_age ON processed_events (processed_at);

CREATE TABLE idempotency_keys (
    idempotency_key VARCHAR(200) PRIMARY KEY,
    operation       VARCHAR(100) NOT NULL,
    request_hash    VARCHAR(128) NOT NULL,
    resource_id     VARCHAR(100),
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,
    expires_at      TIMESTAMPTZ  NOT NULL
);

-- saga_id is the id of the ShortPickReported event that started the saga.
CREATE TABLE fulfillment_sagas (
    saga_id               UUID PRIMARY KEY,
    failed_reservation_id UUID         NOT NULL REFERENCES stock_reservations (reservation_id),
    order_id              VARCHAR(100) NOT NULL,
    sku                   VARCHAR(100) NOT NULL,
    quantity              BIGINT       NOT NULL,
    failed_center_id      VARCHAR(100) NOT NULL,
    replacement_center_id VARCHAR(100),
    state                 VARCHAR(50)  NOT NULL CHECK (state IN ('RESOURCING', 'REASSIGNED', 'FAILED')),
    attempts              INTEGER      NOT NULL DEFAULT 0,
    last_error            TEXT,
    correlation_id        VARCHAR(100) NOT NULL,
    created_at            TIMESTAMPTZ  NOT NULL,
    updated_at            TIMESTAMPTZ  NOT NULL
);
CREATE INDEX idx_saga_pending ON fulfillment_sagas (updated_at) WHERE state = 'RESOURCING';
