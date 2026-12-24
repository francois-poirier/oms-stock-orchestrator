package com.retail.oms.domain.event;

import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.Quantity;
import com.retail.oms.domain.model.Reservation;
import com.retail.oms.domain.model.ReservationGroupId;
import com.retail.oms.domain.model.ReservationId;
import com.retail.oms.domain.model.Sku;
import com.retail.oms.domain.model.StockPosition;
import org.jspecify.annotations.Nullable;

import java.util.List;

/** Facts published through the outbox. The aggregate decides the topic; its id is the partition key. */
public sealed interface DomainEvent {

    enum Aggregate {
        STOCK, RESERVATION, ORDER
    }

    Aggregate aggregate();

    String aggregateId();

    default String type() {
        return getClass().getSimpleName();
    }

    sealed interface ReservationEvent extends DomainEvent {
        Reservation reservation();

        @Override
        default Aggregate aggregate() {
            return Aggregate.RESERVATION;
        }

        @Override
        default String aggregateId() {
            return reservation().id().toString();
        }
    }

    sealed interface OrderEvent extends DomainEvent {
        String orderId();

        @Override
        default Aggregate aggregate() {
            return Aggregate.ORDER;
        }

        @Override
        default String aggregateId() {
            return orderId();
        }
    }

    record StockReserved(Reservation reservation) implements ReservationEvent {
    }

    record ReservationConfirmed(Reservation reservation) implements ReservationEvent {
    }

    record StockReleased(Reservation reservation, ReleaseReason reason) implements ReservationEvent {
    }

    enum ReleaseReason {
        EXPIRED, CANCELLED, PAYMENT_REJECTED, SHORT_PICK, ALLOCATION_TIMEOUT
    }

    /** The goods left the center, so the reservation no longer holds stock. */
    record ReservationFulfilled(Reservation reservation) implements ReservationEvent {
    }

    record OrderReadyForPicking(String orderId, ReservationGroupId groupId, CenterId centerId,
                                List<Item> items) implements OrderEvent {
        public OrderReadyForPicking {
            items = List.copyOf(items);
        }

        public record Item(ReservationId reservationId, Sku sku, Quantity quantity) {
        }
    }

    record OrderReassigned(String orderId, CenterId originalCenterId, Reservation replacement,
                           ReservationId failedReservationId) implements OrderEvent {
    }

    record FulfillmentException(String orderId, Sku sku, Quantity quantity, @Nullable CenterId failedCenterId,
                                Reason reason) implements OrderEvent {
        public enum Reason {
            NO_ALTERNATIVE_CENTER, SOURCING_UNAVAILABLE,
            /** Paid after the reservation was cancelled; needs a human decision. */
            LATE_PAYMENT,
            /** Paid after expiration and no center has the stock any more: refund or backorder. */
            LATE_PAYMENT_OOS,
            /** A confirmed reservation was released because no shipment was ever reported. */
            ALLOCATION_TIMEOUT
        }
    }

    /**
     * Asks store staff to count a SKU after a short pick.
     *
     * @param blocked whether the whole balance is unsellable until the count is done
     */
    record CycleCountRequested(Sku sku, CenterId centerId, Quantity missing, boolean blocked,
                               String orderId) implements DomainEvent {
        @Override
        public Aggregate aggregate() {
            return Aggregate.STOCK;
        }

        @Override
        public String aggregateId() {
            return sku.value() + ":" + centerId.value();
        }
    }

    /** Snapshot of the authoritative position; its version orders updates of the Redis projection. */
    record AtpChanged(StockPosition position) implements DomainEvent {
        @Override
        public Aggregate aggregate() {
            return Aggregate.STOCK;
        }

        @Override
        public String aggregateId() {
            return position.sku().value() + ":" + position.centerId().value();
        }
    }
}
