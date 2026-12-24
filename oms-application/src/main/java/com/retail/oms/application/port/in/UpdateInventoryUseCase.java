package com.retail.oms.application.port.in;

import com.retail.oms.application.model.EventMetadata;
import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.Sku;
import org.jspecify.annotations.Nullable;

public interface UpdateInventoryUseCase {

    Outcome setPhysicalStock(SetPhysicalStock command);

    Outcome adjust(Adjust command);

    /** @param safetyStock new safety stock, or null to keep the current one */
    record SetPhysicalStock(EventMetadata event, Sku sku, CenterId centerId, long physicalQuantity,
                            @Nullable Long safetyStock, long sourceVersion) {
    }

    /** @param releaseQuarantine lifts any quarantine after the stock has been verified (FR-INV-005) */
    record Adjust(EventMetadata event, Sku sku, CenterId centerId, long delta, boolean releaseQuarantine,
                  long sourceVersion) {
    }

    enum Outcome {
        APPLIED, STALE, DUPLICATE_EVENT
    }
}
