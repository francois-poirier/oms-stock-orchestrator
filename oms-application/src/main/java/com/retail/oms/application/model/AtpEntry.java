package com.retail.oms.application.model;

import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.Sku;
import com.retail.oms.domain.model.StockPosition;

import java.time.Instant;

/** Projected ATP of a SKU at a center. The version is that of the authoritative stock row. */
public record AtpEntry(Sku sku, CenterId centerId, long atp, long version, Instant updatedAt) {
    public static AtpEntry of(StockPosition p) {
        return new AtpEntry(p.sku(), p.centerId(), p.availableToPromise(), p.version(), p.updatedAt());
    }
}
