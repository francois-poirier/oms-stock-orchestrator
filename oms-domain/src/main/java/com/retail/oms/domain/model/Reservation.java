package com.retail.oms.domain.model;

import com.retail.oms.domain.exception.IllegalReservationTransitionException;
import com.retail.oms.domain.exception.InvalidValueException;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;

/**
 * One SKU line reserved at one center. Immutable: each transition returns a new instance, and SKU, center and
 * quantity never change after creation (BR-014).
 */
public record Reservation(
        ReservationId id,
        ReservationGroupId groupId,
        @Nullable String orderId,
        @Nullable String cartId,
        Sku sku,
        CenterId centerId,
        Quantity quantity,
        Destination destination,
        ReservationStatus status,
        @Nullable Instant expiresAt,
        @Nullable ReservationId originalReservationId,
        Instant createdAt,
        Instant updatedAt,
        long version) {

    public Reservation {
        if (orderId == null && cartId == null) {
            throw new InvalidValueException("either orderId or cartId is required");
        }
        if (status == ReservationStatus.SOFT && expiresAt == null) {
            throw new InvalidValueException("a SOFT reservation requires an expiration time");
        }
        if (status == ReservationStatus.HARD && expiresAt != null) {
            throw new InvalidValueException("a HARD reservation has no expiration time");
        }
    }

    public static Reservation soft(ReservationGroupId groupId, @Nullable String orderId, @Nullable String cartId,
                                   Sku sku, CenterId centerId, Quantity quantity, Destination destination,
                                   Instant now, Duration ttl) {
        return new Reservation(ReservationId.random(), groupId, orderId, cartId, sku, centerId, quantity, destination,
                ReservationStatus.SOFT, now.plus(ttl), null, now, now, 0);
    }

    /** Re-sourcing creates a new HARD reservation; the failed one is never reactivated. */
    public Reservation replacementAt(CenterId newCenter, Instant now) {
        if (status != ReservationStatus.CANCELLED_SHORT_PICK) {
            throw new IllegalReservationTransitionException("only a short-picked reservation can be replaced, was " + status);
        }
        if (newCenter.equals(centerId)) {
            throw new IllegalReservationTransitionException("the replacement must use a different center");
        }
        return successor(orderId, newCenter, now);
    }

    /** A payment that arrived after expiration gets a new HARD reservation, possibly at the same center. */
    public Reservation reservedAgainAt(CenterId center, String paidOrderId, Instant now) {
        if (status != ReservationStatus.EXPIRED) {
            throw new IllegalReservationTransitionException("only an expired reservation can be reserved again, was " + status);
        }
        return successor(paidOrderId, center, now);
    }

    private Reservation successor(@Nullable String newOrderId, CenterId center, Instant now) {
        return new Reservation(ReservationId.random(), groupId, newOrderId, cartId, sku, center, quantity, destination,
                ReservationStatus.HARD, null, id, now, now, 0);
    }

    public Reservation confirm(String confirmedOrderId, Instant now) {
        requireTransition(ReservationStatus.HARD);
        return new Reservation(id, groupId, confirmedOrderId, cartId, sku, centerId, quantity, destination,
                ReservationStatus.HARD, null, originalReservationId, createdAt, now, version);
    }

    public Reservation expire(Instant now) {
        requireTransition(ReservationStatus.EXPIRED);
        if (!isPastDeadline(now)) {
            throw new IllegalReservationTransitionException("reservation " + id + " has not reached its expiration time");
        }
        return withStatus(ReservationStatus.EXPIRED, now);
    }

    public Reservation cancel(Instant now) {
        return withStatus(ReservationStatus.CANCELLED, now);
    }

    public Reservation shortPick(Instant now) {
        return withStatus(ReservationStatus.CANCELLED_SHORT_PICK, now);
    }

    public Reservation fulfill(Instant now) {
        return withStatus(ReservationStatus.FULFILLED, now);
    }

    public Reservation timeOut(Instant now) {
        return withStatus(ReservationStatus.ALLOCATION_TIMED_OUT, now);
    }

    public boolean isPastDeadline(Instant now) {
        return expiresAt != null && expiresAt.isBefore(now);
    }

    private Reservation withStatus(ReservationStatus target, Instant now) {
        requireTransition(target);
        return new Reservation(id, groupId, orderId, cartId, sku, centerId, quantity, destination, target, expiresAt,
                originalReservationId, createdAt, now, version);
    }

    private void requireTransition(ReservationStatus target) {
        if (!status.canTransitionTo(target)) {
            throw new IllegalReservationTransitionException(
                    "reservation " + id + " cannot transition from " + status + " to " + target);
        }
    }
}
