CREATE TABLE fulfillment_centers (
    center_id        VARCHAR(100) PRIMARY KEY,
    fulfillment_type VARCHAR(40)  NOT NULL CHECK (fulfillment_type IN ('SHIP_FROM_STORE', 'SHIP_FROM_WAREHOUSE')),
    country          VARCHAR(100) NOT NULL,
    postal_code      VARCHAR(100) NOT NULL,
    active           BOOLEAN      NOT NULL DEFAULT TRUE
);

CREATE TABLE inventory_stock (
    sku             VARCHAR(100) NOT NULL,
    center_id       VARCHAR(100) NOT NULL,
    physical_qty    BIGINT       NOT NULL,
    reserved_qty    BIGINT       NOT NULL DEFAULT 0 CHECK (reserved_qty >= 0),
    quarantined_qty BIGINT       NOT NULL DEFAULT 0 CHECK (quarantined_qty >= 0),
    safety_stock    BIGINT       NOT NULL DEFAULT 0 CHECK (safety_stock >= 0),
    quarantine      BOOLEAN      NOT NULL DEFAULT FALSE,
    source_version  BIGINT,
    version         BIGINT       NOT NULL DEFAULT 0,
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (sku, center_id)
);

-- One row per SKU line. Lines of one checkout share group_id, which the REST API exposes as the reservation id.
CREATE TABLE stock_reservations (
    reservation_id          UUID PRIMARY KEY,
    group_id                UUID         NOT NULL,
    order_id                VARCHAR(100),
    cart_id                 VARCHAR(100),
    sku                     VARCHAR(100) NOT NULL,
    center_id               VARCHAR(100) NOT NULL,
    quantity                BIGINT       NOT NULL CHECK (quantity > 0),
    dest_country            VARCHAR(100) NOT NULL,
    dest_postal_code        VARCHAR(100) NOT NULL,
    status                  VARCHAR(40)  NOT NULL
        CHECK (status IN ('SOFT', 'HARD', 'EXPIRED', 'CANCELLED', 'CANCELLED_SHORT_PICK')),
    expires_at              TIMESTAMPTZ,
    original_reservation_id UUID REFERENCES stock_reservations (reservation_id),
    created_at              TIMESTAMPTZ  NOT NULL,
    updated_at              TIMESTAMPTZ  NOT NULL,
    version                 BIGINT       NOT NULL DEFAULT 0,
    CHECK (order_id IS NOT NULL OR cart_id IS NOT NULL),
    CHECK (status <> 'SOFT' OR expires_at IS NOT NULL),
    CHECK (status <> 'HARD' OR expires_at IS NULL)
);

CREATE INDEX idx_reservation_expiry ON stock_reservations (expires_at, reservation_id) WHERE status = 'SOFT';
CREATE INDEX idx_reservation_order ON stock_reservations (order_id);
CREATE INDEX idx_reservation_group ON stock_reservations (group_id);
CREATE INDEX idx_reservation_sku_center ON stock_reservations (sku, center_id);
-- A failed reservation is replaced at most once.
CREATE UNIQUE INDEX uq_reservation_replacement ON stock_reservations (original_reservation_id)
    WHERE original_reservation_id IS NOT NULL;
