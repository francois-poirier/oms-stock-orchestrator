package com.retail.oms.application.port.in;

import com.retail.oms.domain.model.FulfillmentCenter.FulfillmentType;
import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.Quantity;
import com.retail.oms.domain.model.Sku;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.List;

public interface QueryAvailabilityUseCase {

    /** Eventually consistent read of the ATP projection. It never authorizes a reservation. */
    Availability query(Query query);

    record Query(Sku sku, Quantity quantity, @Nullable String postalCode) {
    }

    /** @param available whether a single center can serve the requested quantity */
    record Availability(Sku sku, Quantity requested, boolean available, long totalAtp, Instant asOf,
                        List<Option> options) {
    }

    record Option(CenterId centerId, long atp, FulfillmentType fulfillmentType) {
    }
}
