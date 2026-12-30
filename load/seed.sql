-- Test data for the load tests. Destroys everything in the database: only for the disposable load-test stack.
TRUNCATE fulfillment_centers, inventory_stock, fulfillment_sagas, late_payment_sagas, stock_reservations,
    outbox_events, processed_events, idempotency_keys;

INSERT INTO fulfillment_centers (center_id, fulfillment_type, country, postal_code) VALUES
    ('MADRID-01', 'SHIP_FROM_STORE', 'ES', '28001'),
    ('MADRID-02', 'SHIP_FROM_STORE', 'ES', '28020'),
    ('BARCELONA-01', 'SHIP_FROM_STORE', 'ES', '08001'),
    ('VALENCIA-01', 'SHIP_FROM_STORE', 'ES', '46001'),
    ('ALMACEN-CENTRAL', 'SHIP_FROM_WAREHOUSE', 'ES', '50001');

-- A wide catalogue with plenty of stock.
INSERT INTO inventory_stock (sku, center_id, physical_qty)
SELECT 'SKU-' || n, center_id, 100000 FROM generate_series(1, 1000) n CROSS JOIN fulfillment_centers;

-- One article everybody wants, with fewer units (1000) than will be requested.
INSERT INTO inventory_stock (sku, center_id, physical_qty)
SELECT 'HOT', center_id, 200 FROM fulfillment_centers;
