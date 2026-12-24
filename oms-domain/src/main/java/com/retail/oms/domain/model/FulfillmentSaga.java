package com.retail.oms.domain.model;

import com.retail.oms.domain.exception.InvalidValueException;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.UUID;

/**
 * Short-pick recovery that spans two transactions with a remote call between them. Its id is the id of the
 * triggering event, so a redelivered event finds and resumes its own saga.
 */
public record FulfillmentSaga(UUID id, ReservationId failedReservationId, String orderId, Sku sku, Quantity quantity,
                              CenterId failedCenterId, @Nullable CenterId replacementCenterId, State state,
                              int attempts, @Nullable String lastError, String correlationId,
                              Instant createdAt, Instant updatedAt) {

    public enum State {
        RESOURCING, REASSIGNED, FAILED
    }

    public static FulfillmentSaga start(UUID eventId, Reservation failed, String orderId, String correlationId, Instant now) {
        return new FulfillmentSaga(eventId, failed.id(), orderId, failed.sku(), failed.quantity(), failed.centerId(),
                null, State.RESOURCING, 0, null, correlationId, now, now);
    }

    public boolean isPending() {
        return state == State.RESOURCING;
    }

    public FulfillmentSaga reassigned(CenterId replacement, Instant now) {
        requirePending();
        return with(replacement, State.REASSIGNED, attempts + 1, null, now);
    }

    public FulfillmentSaga failed(String reason, Instant now) {
        requirePending();
        return with(null, State.FAILED, attempts + 1, reason, now);
    }

    /** A transient failure: stays pending until {@code maxAttempts} is reached, then fails for good. */
    public FulfillmentSaga attemptFailed(String error, int maxAttempts, Instant now) {
        requirePending();
        return with(null, attempts + 1 >= maxAttempts ? State.FAILED : State.RESOURCING, attempts + 1, error, now);
    }

    private void requirePending() {
        if (!isPending()) {
            throw new InvalidValueException("saga " + id + " already finished as " + state);
        }
    }

    private FulfillmentSaga with(@Nullable CenterId replacement, State newState, int newAttempts,
                                 @Nullable String error, Instant now) {
        return new FulfillmentSaga(id, failedReservationId, orderId, sku, quantity, failedCenterId, replacement,
                newState, newAttempts, error, correlationId, createdAt, now);
    }
}
