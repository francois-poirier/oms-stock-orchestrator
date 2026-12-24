package com.retail.oms.application.service;

import com.retail.oms.application.model.EventMetadata;
import com.retail.oms.application.port.in.UpdateInventoryUseCase;
import com.retail.oms.application.port.out.InventoryPort;
import com.retail.oms.application.port.out.OutboxPort;
import com.retail.oms.application.port.out.OutboxPort.Trace;
import com.retail.oms.application.port.out.ProcessedEventPort;
import com.retail.oms.application.port.out.TransactionPort;
import com.retail.oms.domain.event.DomainEvent.AtpChanged;
import com.retail.oms.domain.model.StockPosition;

import java.util.Optional;
import java.util.function.Supplier;

public final class InventoryService implements UpdateInventoryUseCase {
    private final TransactionPort transactions;
    private final InventoryPort inventory;
    private final OutboxPort outbox;
    private final ProcessedEventPort processedEvents;

    public InventoryService(TransactionPort transactions, InventoryPort inventory, OutboxPort outbox,
                            ProcessedEventPort processedEvents) {
        this.transactions = transactions;
        this.inventory = inventory;
        this.outbox = outbox;
        this.processedEvents = processedEvents;
    }

    @Override
    public Outcome setPhysicalStock(SetPhysicalStock c) {
        return apply(c.event(), () -> inventory.setPhysical(c.sku(), c.centerId(), c.physicalQuantity(),
                c.safetyStock(), c.sourceVersion()));
    }

    @Override
    public Outcome adjust(Adjust c) {
        return apply(c.event(), () -> inventory.adjust(c.sku(), c.centerId(), c.delta(), c.releaseQuarantine(),
                c.sourceVersion()));
    }

    private Outcome apply(EventMetadata event, Supplier<Optional<StockPosition>> change) {
        return transactions.inTransaction(() -> {
            if (!processedEvents.register(event)) {
                return Outcome.DUPLICATE_EVENT;
            }
            var position = change.get();
            position.ifPresent(p ->
                    outbox.append(new AtpChanged(p), new Trace(event.correlationId(), event.eventId())));
            return position.isPresent() ? Outcome.APPLIED : Outcome.STALE;
        });
    }
}
