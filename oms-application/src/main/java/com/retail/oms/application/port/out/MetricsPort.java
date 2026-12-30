package com.retail.oms.application.port.out;

public interface MetricsPort {
    void reservationAttempt(ReservationOutcome outcome);

    void allocationConflict();

    void latePayment(LatePaymentOutcome outcome);

    void reservationsExpired(int count);

    void allocationsTimedOut(int count);

    void resourcing(ResourcingOutcome outcome);

    enum ReservationOutcome {
        CREATED, REPLAYED, OUT_OF_STOCK, SOURCING_UNAVAILABLE
    }

    enum LatePaymentOutcome {
        RECOVERED, OUT_OF_STOCK, UNAVAILABLE, ESCALATED
    }

    enum ResourcingOutcome {
        REASSIGNED, NO_ALTERNATIVE, UNAVAILABLE
    }
}
