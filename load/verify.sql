-- Every count must be zero.
SELECT 'oversold positions' AS check, count(*) FROM inventory_stock
    WHERE reserved_qty + quarantined_qty + safety_stock > physical_qty
UNION ALL
SELECT 'positions not matching their reservations', count(*) FROM inventory_stock s
    WHERE s.reserved_qty <> (SELECT COALESCE(sum(r.quantity), 0) FROM stock_reservations r
        WHERE r.sku = s.sku AND r.center_id = s.center_id AND r.status IN ('SOFT', 'HARD'));
