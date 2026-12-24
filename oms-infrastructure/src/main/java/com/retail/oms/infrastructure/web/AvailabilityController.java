package com.retail.oms.infrastructure.web;

import com.retail.oms.application.port.in.QueryAvailabilityUseCase;
import com.retail.oms.domain.model.Quantity;
import com.retail.oms.domain.model.Sku;
import org.jspecify.annotations.Nullable;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;

@RestController
class AvailabilityController {
    record AvailabilityResponse(String sku, long requestedQuantity, boolean available, long totalAtp, Instant asOf,
                                List<OptionResponse> options) {
    }

    record OptionResponse(String centerId, long atp, String fulfillmentType) {
    }

    private final QueryAvailabilityUseCase queryAvailability;

    AvailabilityController(QueryAvailabilityUseCase queryAvailability) {
        this.queryAvailability = queryAvailability;
    }

    @GetMapping("/api/v1/availability")
    AvailabilityResponse query(@RequestParam String sku, @RequestParam(defaultValue = "1") long quantity,
                               @RequestParam(required = false) @Nullable String postalCode) {
        var a = queryAvailability.query(
                new QueryAvailabilityUseCase.Query(new Sku(sku), new Quantity(quantity), postalCode));
        return new AvailabilityResponse(a.sku().value(), a.requested().value(), a.available(), a.totalAtp(), a.asOf(),
                a.options().stream().map(o -> new OptionResponse(o.centerId().value(), o.atp(),
                        o.fulfillmentType().name())).toList());
    }
}
