package com.retail.oms.domain.model;

import java.util.UUID;

/** Identifies all lines reserved by one checkout. This is the {@code reservationId} exposed by the REST API. */
public record ReservationGroupId(UUID value) {
    public static ReservationGroupId random() {
        return new ReservationGroupId(UUID.randomUUID());
    }

    @Override
    public String toString() {
        return value.toString();
    }
}
