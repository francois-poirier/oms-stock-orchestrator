package com.retail.oms.application.service;

import com.retail.oms.application.port.out.InventoryPort;
import com.retail.oms.application.port.out.OutboxPort;
import com.retail.oms.application.port.out.OutboxPort.Trace;
import com.retail.oms.application.port.out.ReservationRepositoryPort;
import com.retail.oms.domain.event.DomainEvent.AtpChanged;
import com.retail.oms.domain.event.DomainEvent.ReleaseReason;
import com.retail.oms.domain.event.DomainEvent.StockReleased;
import com.retail.oms.domain.model.Reservation;

import java.util.Comparator;
import java.util.List;
import java.util.function.UnaryOperator;

/** Ends reservations and gives their stock back, together with the matching events. Runs in the caller's transaction. */
final class StockReleaser {
    private final ReservationRepositoryPort reservations;
    private final InventoryPort inventory;
    private final OutboxPort outbox;

    StockReleaser(ReservationRepositoryPort reservations, InventoryPort inventory, OutboxPort outbox) {
        this.reservations = reservations;
        this.inventory = inventory;
        this.outbox = outbox;
    }

    /** @param transition the domain transition to apply; it rejects reservations that no longer hold stock */
    void release(List<Reservation> lines, UnaryOperator<Reservation> transition, ReleaseReason reason, Trace trace) {
        for (Reservation line : lines.stream().sorted(Comparator.comparing(Reservation::sku)).toList()) {
            Reservation ended = transition.apply(line);
            reservations.update(ended);
            var position = inventory.release(ended.sku(), ended.centerId(), ended.quantity());
            outbox.append(new StockReleased(ended, reason), trace);
            outbox.append(new AtpChanged(position), trace);
        }
    }
}
