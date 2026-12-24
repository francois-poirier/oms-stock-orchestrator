package com.retail.oms.application.port.in;

import com.retail.oms.domain.model.ReservationGroup;
import com.retail.oms.domain.model.ReservationGroupId;

public interface CancelReservationUseCase {

    /** Releases every active line. Cancelling a finished reservation changes nothing. */
    ReservationGroup cancel(Command command);

    record Command(ReservationGroupId reservationId, String idempotencyKey, String correlationId) {
    }
}
