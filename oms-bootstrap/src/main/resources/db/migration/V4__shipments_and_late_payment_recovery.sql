ALTER TABLE stock_reservations DROP CONSTRAINT stock_reservations_status_check;
ALTER TABLE stock_reservations ADD CONSTRAINT stock_reservations_status_check CHECK (status IN
    ('SOFT', 'HARD', 'EXPIRED', 'CANCELLED', 'CANCELLED_SHORT_PICK', 'FULFILLED', 'ALLOCATION_TIMED_OUT'));

-- Finds confirmed reservations that were never reported as shipped.
CREATE INDEX idx_reservation_hard_age ON stock_reservations (updated_at, reservation_id) WHERE status = 'HARD';

-- saga_id is the id of the late PaymentConfirmed event. A group is recovered at most once.
CREATE TABLE late_payment_sagas (
    saga_id        UUID PRIMARY KEY,
    group_id       UUID         NOT NULL UNIQUE,
    order_id       VARCHAR(100) NOT NULL,
    payment_id     VARCHAR(100),
    state          VARCHAR(50)  NOT NULL CHECK (state IN ('RESERVING', 'RESERVED', 'FAILED')),
    attempts       INTEGER      NOT NULL DEFAULT 0,
    last_error     TEXT,
    correlation_id VARCHAR(100) NOT NULL,
    created_at     TIMESTAMPTZ  NOT NULL,
    updated_at     TIMESTAMPTZ  NOT NULL
);
CREATE INDEX idx_late_payment_pending ON late_payment_sagas (updated_at) WHERE state = 'RESERVING';
