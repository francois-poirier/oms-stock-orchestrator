package com.retail.oms.domain.model;

import java.util.UUID;

/** Identifies one reserved SKU line at one center. */
public record ReservationId(UUID value) {
    public static ReservationId random() {
        return new ReservationId(UUID.randomUUID());
    }

    @Override
    public String toString() {
        return value.toString();
    }
}
