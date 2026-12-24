package com.retail.oms.application.service;

import com.retail.oms.application.port.in.ConfirmShipmentUseCase;
import com.retail.oms.application.port.out.ClockPort;
import com.retail.oms.application.port.out.InventoryPort;
import com.retail.oms.application.port.out.OutboxPort;
import com.retail.oms.application.port.out.OutboxPort.Trace;
import com.retail.oms.application.port.out.ProcessedEventPort;
import com.retail.oms.application.port.out.ReservationRepositoryPort;
import com.retail.oms.application.port.out.TransactionPort;
import com.retail.oms.domain.event.DomainEvent.AtpChanged;
import com.retail.oms.domain.event.DomainEvent.ReservationFulfilled;
import com.retail.oms.domain.exception.InvalidValueException;
import com.retail.oms.domain.exception.ReservationNotFoundException;
import com.retail.oms.domain.model.Reservation;
import com.retail.oms.domain.model.ReservationStatus;

public final class ShipmentService implements ConfirmShipmentUseCase {
    private final TransactionPort transactions;
    private final ReservationRepositoryPort reservations;
    private final InventoryPort inventory;
    private final OutboxPort outbox;
    private final ProcessedEventPort processedEvents;
    private final ClockPort clock;

    public ShipmentService(TransactionPort transactions, ReservationRepositoryPort reservations,
                           InventoryPort inventory, OutboxPort outbox, ProcessedEventPort processedEvents,
                           ClockPort clock) {
        this.transactions = transactions;
        this.reservations = reservations;
        this.inventory = inventory;
        this.outbox = outbox;
        this.processedEvents = processedEvents;
        this.clock = clock;
    }

    @Override
    public void confirmShipment(ShipmentCommand command) {
        transactions.inTransaction(() -> {
            if (processedEvents.register(command.event())) {
                ship(command);
            }
            return true;
        });
    }

    private void ship(ShipmentCommand command) {
        var lines = reservations.lockByOrder(command.orderId()).stream()
                .filter(r -> r.sku().equals(command.sku()) && r.centerId().equals(command.centerId())).toList();
        var hard = lines.stream().filter(r -> r.status() == ReservationStatus.HARD).findFirst();
        if (hard.isEmpty()) {
            if (lines.stream().anyMatch(r -> r.status() == ReservationStatus.FULFILLED)) {
                return; // reported twice under different event ids
            }
            // Goods left without a confirmed reservation: dead-lettered for investigation.
            throw new ReservationNotFoundException("no confirmed reservation of order " + command.orderId()
                    + " for " + command.sku().value() + " at " + command.centerId().value());
        }
        Reservation reservation = hard.get();
        if (!reservation.quantity().equals(command.quantity())) {
            throw new InvalidValueException("shipped " + command.quantity().value() + " units but "
                    + reservation.quantity().value() + " are reserved");
        }
        Reservation fulfilled = reservation.fulfill(clock.now());
        reservations.update(fulfilled);
        var position = inventory.ship(command.sku(), command.centerId(), command.quantity(), command.sourceVersion());
        var trace = new Trace(command.event().correlationId(), command.event().eventId());
        outbox.append(new ReservationFulfilled(fulfilled), trace);
        outbox.append(new AtpChanged(position), trace);
    }
}
