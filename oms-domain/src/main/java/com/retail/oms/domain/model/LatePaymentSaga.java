package com.retail.oms.domain.model;

import com.retail.oms.domain.exception.InvalidValueException;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.UUID;

/**
 * Attempts to reserve stock again for a payment that arrived after its reservation expired. Its id is the id of the
 * payment event, so a redelivered event resumes its own saga.
 */
public record LatePaymentSaga(UUID id, ReservationGroupId groupId, String orderId, @Nullable String paymentId,
                              State state, int attempts, @Nullable String lastError, String correlationId,
                              Instant createdAt, Instant updatedAt) {

    public enum State {
        RESERVING, RESERVED, FAILED
    }

    public static LatePaymentSaga start(UUID eventId, ReservationGroupId groupId, String orderId,
                                        @Nullable String paymentId, String correlationId, Instant now) {
        return new LatePaymentSaga(eventId, groupId, orderId, paymentId, State.RESERVING, 0, null, correlationId, now, now);
    }

    public boolean isPending() {
        return state == State.RESERVING;
    }

    public LatePaymentSaga reserved(Instant now) {
        return with(State.RESERVED, null, now);
    }

    public LatePaymentSaga failed(String reason, Instant now) {
        return with(State.FAILED, reason, now);
    }

    /** A transient failure: stays pending until {@code maxAttempts} is reached, then fails for good. */
    public LatePaymentSaga attemptFailed(String error, int maxAttempts, Instant now) {
        return with(attempts + 1 >= maxAttempts ? State.FAILED : State.RESERVING, error, now);
    }

    private LatePaymentSaga with(State newState, @Nullable String error, Instant now) {
        if (!isPending()) {
            throw new InvalidValueException("saga " + id + " already finished as " + state);
        }
        return new LatePaymentSaga(id, groupId, orderId, paymentId, newState, attempts + 1, error, correlationId,
                createdAt, now);
    }
}
