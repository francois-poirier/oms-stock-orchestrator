package com.retail.oms.application.port.out;

import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.Destination;
import com.retail.oms.domain.model.Quantity;
import com.retail.oms.domain.model.Sku;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.Set;

/** Remote decision about where to fulfill. Must be called outside any database transaction. */
public interface SourcingPort {

    /**
     * Centers able to fulfill every line, best first; empty when there are none.
     *
     * @throws com.retail.oms.application.exception.SourcingUnavailableException when no answer can be obtained
     */
    List<CenterId> rankCandidates(Request request);

    record Request(List<Line> lines, Destination destination, Set<CenterId> excludedCenters,
                   @Nullable String orderId, String correlationId) {
    }

    record Line(Sku sku, Quantity quantity) {
    }
}
