package com.retail.oms.application.port.in;

import com.retail.oms.application.model.EventMetadata;
import com.retail.oms.domain.model.ReservationGroupId;
import org.jspecify.annotations.Nullable;

public interface ConfirmReservationUseCase {

    Outcome confirm(PaymentCommand command);

    /** Without a reservation id, the newest matching reservation of the order is used. */
    record PaymentCommand(EventMetadata event, String orderId, @Nullable ReservationGroupId reservationId,
                          @Nullable String paymentId) {
    }

    enum Outcome {
        CONFIRMED, ALREADY_CONFIRMED, DUPLICATE_EVENT,
        /** The stock was already released: reserved again if it had expired, escalated if it was cancelled. */
        LATE_PAYMENT
    }
}
