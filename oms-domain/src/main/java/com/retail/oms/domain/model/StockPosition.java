package com.retail.oms.domain.model;

import com.retail.oms.domain.exception.InvalidValueException;

import java.time.Instant;

/**
 * Stock of a SKU at a center. Physical stock may be negative when the source reports it (FR-INV-006); the
 * sellable quantity never is.
 */
public record StockPosition(Sku sku, CenterId centerId, long physical, long reserved, long quarantined,
                            long safetyStock, boolean quarantine, long version, Instant updatedAt) {

    public StockPosition {
        if (reserved < 0 || quarantined < 0 || safetyStock < 0) {
            throw new InvalidValueException("reserved, quarantined and safety stock must not be negative");
        }
    }

    public long availableToPromise() {
        return quarantine ? 0 : Math.max(0, physical - reserved - quarantined - safetyStock);
    }
}
