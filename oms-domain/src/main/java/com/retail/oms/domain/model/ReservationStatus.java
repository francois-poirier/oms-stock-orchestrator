package com.retail.oms.domain.model;

import java.util.Set;

public enum ReservationStatus {
    SOFT, HARD, EXPIRED, CANCELLED, CANCELLED_SHORT_PICK,
    /** The goods left the center. */
    FULFILLED,
    /** Confirmed, but neither shipped nor cancelled within the hard-allocation TTL. */
    ALLOCATION_TIMED_OUT;

    private Set<ReservationStatus> successors() {
        return switch (this) {
            case SOFT -> Set.of(HARD, EXPIRED, CANCELLED);
            case HARD -> Set.of(CANCELLED, CANCELLED_SHORT_PICK, FULFILLED, ALLOCATION_TIMED_OUT);
            case EXPIRED, CANCELLED, CANCELLED_SHORT_PICK, FULFILLED, ALLOCATION_TIMED_OUT -> Set.of();
        };
    }

    public boolean canTransitionTo(ReservationStatus target) {
        return successors().contains(target);
    }

    /** Whether a reservation in this status proves that its payment was already processed. */
    public boolean impliesPayment() {
        return switch (this) {
            case HARD, CANCELLED_SHORT_PICK, FULFILLED, ALLOCATION_TIMED_OUT -> true;
            case SOFT, EXPIRED, CANCELLED -> false;
        };
    }

    /** Active reservations hold stock; terminal ones never do. */
    public boolean isActive() {
        return !isTerminal();
    }

    public boolean isTerminal() {
        return successors().isEmpty();
    }
}
