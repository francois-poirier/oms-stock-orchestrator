package com.retail.oms.application.port.in;

import com.retail.oms.domain.model.ReservationGroupId;

import java.util.List;

public interface ExpireReservationsUseCase {

    /** Expires one bounded batch, each checkout in its own transaction so that one failure does not block others. */
    BatchResult expireBatch();

    /** Releases one batch of confirmed reservations that were never reported as shipped, and escalates each. */
    BatchResult timeOutStaleAllocations();

    /** @param fullBatch whether more expired reservations are probably waiting */
    record BatchResult(int expired, boolean fullBatch, List<Failure> failures) {
    }

    record Failure(ReservationGroupId reservationId, RuntimeException cause) {
    }
}
