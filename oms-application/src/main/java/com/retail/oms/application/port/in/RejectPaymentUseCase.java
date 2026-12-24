package com.retail.oms.application.port.in;

public interface RejectPaymentUseCase {
    /** Releases the SOFT reservation the payment was meant for, if there still is one. */
    void reject(ConfirmReservationUseCase.PaymentCommand command);
}
