package com.retail.oms.application.port.in;

import com.retail.oms.application.model.EventMetadata;
import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.Quantity;
import com.retail.oms.domain.model.Sku;

public interface HandleShortPickUseCase {

    /** Compensates the failed center, then re-sources. Safe to repeat after a crash or a transient failure. */
    void handle(ShortPickCommand command);

    /** Resumes sagas left pending by a crash or by exhausted event retries. Returns how many were finished. */
    int resumePending();

    record ShortPickCommand(EventMetadata event, String orderId, Sku sku, Quantity missingQuantity,
                            CenterId failedCenterId) {
    }
}
