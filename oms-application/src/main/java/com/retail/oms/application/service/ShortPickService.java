package com.retail.oms.application.service;

import com.retail.oms.application.exception.SourcingUnavailableException;
import com.retail.oms.application.exception.TransientFailureException;
import com.retail.oms.application.port.in.HandleShortPickUseCase;
import com.retail.oms.application.port.out.ClockPort;
import com.retail.oms.application.port.out.InventoryPort;
import com.retail.oms.application.port.out.MetricsPort;
import com.retail.oms.application.port.out.MetricsPort.ResourcingOutcome;
import com.retail.oms.application.port.out.OutboxPort;
import com.retail.oms.application.port.out.OutboxPort.Trace;
import com.retail.oms.application.port.out.ProcessedEventPort;
import com.retail.oms.application.port.out.ReservationRepositoryPort;
import com.retail.oms.application.port.out.SagaRepositoryPort;
import com.retail.oms.application.port.out.SourcingPort;
import com.retail.oms.application.port.out.TransactionPort;
import com.retail.oms.domain.event.DomainEvent.AtpChanged;
import com.retail.oms.domain.event.DomainEvent.CycleCountRequested;
import com.retail.oms.domain.event.DomainEvent.FulfillmentException;
import com.retail.oms.domain.event.DomainEvent.OrderReassigned;
import com.retail.oms.domain.event.DomainEvent.ReleaseReason;
import com.retail.oms.domain.event.DomainEvent.StockReleased;
import com.retail.oms.domain.exception.ReservationNotFoundException;
import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.FulfillmentSaga;
import com.retail.oms.domain.model.Reservation;
import com.retail.oms.domain.model.ReservationStatus;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Short-pick saga. Transaction A compensates the failed center and records the saga; sourcing runs outside any
 * transaction; transaction B reserves the replacement or gives up. The persisted saga makes the gap recoverable.
 */
public final class ShortPickService implements HandleShortPickUseCase {
    private static final int RESUME_BATCH = 100;

    private final TransactionPort transactions;
    private final ReservationRepositoryPort reservations;
    private final InventoryPort inventory;
    private final OutboxPort outbox;
    private final ProcessedEventPort processedEvents;
    private final SagaRepositoryPort sagas;
    private final SourcingPort sourcing;
    private final ClockPort clock;
    private final MetricsPort metrics;
    private final ReservationSettings settings;

    public ShortPickService(TransactionPort transactions, ReservationRepositoryPort reservations,
                            InventoryPort inventory, OutboxPort outbox, ProcessedEventPort processedEvents,
                            SagaRepositoryPort sagas, SourcingPort sourcing, ClockPort clock, MetricsPort metrics,
                            ReservationSettings settings) {
        this.transactions = transactions;
        this.reservations = reservations;
        this.inventory = inventory;
        this.outbox = outbox;
        this.processedEvents = processedEvents;
        this.sagas = sagas;
        this.sourcing = sourcing;
        this.clock = clock;
        this.metrics = metrics;
        this.settings = settings;
    }

    @Override
    public void handle(ShortPickCommand command) {
        transactions.inTransaction(() -> {
            if (processedEvents.register(command.event())) {
                compensate(command);
            }
            return true;
        });
        // Also reached for a redelivered event, whose saga may still be waiting for its second half.
        resource(command.event().eventId());
    }

    @Override
    public int resumePending() {
        int finished = 0;
        for (UUID id : sagas.findPending(settings.sagaResumeDelay(), RESUME_BATCH)) {
            try {
                resource(id);
                finished++;
            } catch (TransientFailureException e) {
                // The attempt is recorded on the saga; it is retried on a later run until attempts are exhausted.
            }
        }
        return finished;
    }

    private void compensate(ShortPickCommand command) {
        List<Reservation> atCenter = reservations.lockByOrder(command.orderId()).stream()
                .filter(r -> r.sku().equals(command.sku()) && r.centerId().equals(command.failedCenterId()))
                .toList();
        Optional<Reservation> hard = atCenter.stream().filter(r -> r.status() == ReservationStatus.HARD).findFirst();
        if (hard.isEmpty()) {
            if (atCenter.stream().anyMatch(r -> r.status().isTerminal())) {
                return; // already short-picked under another event id, or cancelled meanwhile
            }
            throw new ReservationNotFoundException("no confirmed reservation of order " + command.orderId()
                    + " for " + command.sku().value() + " at " + command.failedCenterId().value());
        }
        Instant now = clock.now();
        var trace = new Trace(command.event().correlationId(), command.event().eventId());
        Reservation failed = hard.get().shortPick(now);
        reservations.update(failed);
        var position = inventory.releaseToQuarantine(failed.sku(), failed.centerId(), failed.quantity(),
                command.missingQuantity(),
                settings.quarantinePolicy().blockAtOrBelow(settings.quarantineThreshold()));
        sagas.insert(FulfillmentSaga.start(command.event().eventId(), failed, command.orderId(),
                command.event().correlationId(), now));
        outbox.append(new StockReleased(failed, ReleaseReason.SHORT_PICK), trace);
        outbox.append(new AtpChanged(position), trace);
        outbox.append(new CycleCountRequested(failed.sku(), failed.centerId(), command.missingQuantity(),
                position.quarantine(), command.orderId()), trace);
    }

    private void resource(UUID sagaId) {
        var pending = sagas.find(sagaId).filter(FulfillmentSaga::isPending);
        if (pending.isEmpty()) {
            return;
        }
        FulfillmentSaga saga = pending.get();
        Reservation failed = reservations.findById(saga.failedReservationId()).orElseThrow();
        Set<CenterId> excluded = reservations.findByGroup(failed.groupId()).stream()
                .filter(r -> r.sku().equals(failed.sku()) && r.status() == ReservationStatus.CANCELLED_SHORT_PICK)
                .map(Reservation::centerId).collect(Collectors.toSet());
        List<CenterId> candidates;
        try {
            candidates = sourcing.rankCandidates(new SourcingPort.Request(
                    List.of(new SourcingPort.Line(failed.sku(), failed.quantity())), failed.destination(), excluded,
                    saga.orderId(), saga.correlationId()));
        } catch (SourcingUnavailableException e) {
            if (recordFailedAttempt(sagaId, e)) {
                return;
            }
            throw e;
        }
        // The exclusion is enforced here too, whatever the sourcing engine answers (BR-009).
        var allowed = candidates.stream().filter(c -> !excluded.contains(c)).toList();
        Optional<ResourcingOutcome> outcome = transactions.inTransaction(() -> reassign(sagaId, failed, allowed));
        outcome.ifPresent(metrics::resourcing);
    }

    private Optional<ResourcingOutcome> reassign(UUID sagaId, Reservation failed, List<CenterId> candidates) {
        var locked = sagas.lock(sagaId).filter(FulfillmentSaga::isPending);
        if (locked.isEmpty()) {
            return Optional.empty(); // a concurrent run finished it
        }
        FulfillmentSaga saga = locked.get();
        Instant now = clock.now();
        var trace = trace(saga);
        for (CenterId center : candidates) {
            var position = inventory.tryReserve(failed.sku(), center, failed.quantity());
            if (position.isPresent()) {
                Reservation replacement = failed.replacementAt(center, now);
                reservations.insert(replacement);
                sagas.update(saga.reassigned(center, now));
                outbox.append(new OrderReassigned(saga.orderId(), failed.centerId(), replacement, failed.id()), trace);
                outbox.append(new AtpChanged(position.get()), trace);
                return Optional.of(ResourcingOutcome.REASSIGNED);
            }
        }
        sagas.update(saga.failed("no alternative center", now));
        appendException(saga, FulfillmentException.Reason.NO_ALTERNATIVE_CENTER);
        return Optional.of(ResourcingOutcome.NO_ALTERNATIVE);
    }

    /** Returns true when no further attempt should be made. */
    private boolean recordFailedAttempt(UUID sagaId, SourcingUnavailableException cause) {
        boolean finished = transactions.inTransaction(() -> {
            var locked = sagas.lock(sagaId).filter(FulfillmentSaga::isPending);
            if (locked.isEmpty()) {
                return true;
            }
            var updated = locked.get().attemptFailed(String.valueOf(cause.getMessage()),
                    settings.maxResourcingAttempts(), clock.now());
            sagas.update(updated);
            if (!updated.isPending()) {
                appendException(updated, FulfillmentException.Reason.SOURCING_UNAVAILABLE);
            }
            return !updated.isPending();
        });
        metrics.resourcing(ResourcingOutcome.UNAVAILABLE);
        return finished;
    }

    private void appendException(FulfillmentSaga saga, FulfillmentException.Reason reason) {
        outbox.append(new FulfillmentException(saga.orderId(), saga.sku(), saga.quantity(), saga.failedCenterId(),
                reason), trace(saga));
    }

    private static Trace trace(FulfillmentSaga saga) {
        return new Trace(saga.correlationId(), saga.id());
    }
}
