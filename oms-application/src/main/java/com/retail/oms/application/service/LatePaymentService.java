package com.retail.oms.application.service;

import com.retail.oms.application.exception.SourcingUnavailableException;
import com.retail.oms.application.exception.TransientFailureException;
import com.retail.oms.application.port.in.ConfirmReservationUseCase.PaymentCommand;
import com.retail.oms.application.port.in.RecoverLatePaymentsUseCase;
import com.retail.oms.application.port.out.CenterDirectoryPort;
import com.retail.oms.application.port.out.ClockPort;
import com.retail.oms.application.port.out.InventoryPort;
import com.retail.oms.application.port.out.LatePaymentSagaRepositoryPort;
import com.retail.oms.application.port.out.MetricsPort;
import com.retail.oms.application.port.out.MetricsPort.LatePaymentOutcome;
import com.retail.oms.application.port.out.OutboxPort;
import com.retail.oms.application.port.out.OutboxPort.Trace;
import com.retail.oms.application.port.out.ReservationRepositoryPort;
import com.retail.oms.application.port.out.SourcingPort;
import com.retail.oms.application.port.out.TransactionPort;
import com.retail.oms.domain.event.DomainEvent.AtpChanged;
import com.retail.oms.domain.event.DomainEvent.FulfillmentException;
import com.retail.oms.domain.event.DomainEvent.OrderReadyForPicking;
import com.retail.oms.domain.event.DomainEvent.ReservationConfirmed;
import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.LatePaymentSaga;
import com.retail.oms.domain.model.Reservation;
import com.retail.oms.domain.model.ReservationGroup;
import com.retail.oms.domain.model.ReservationStatus;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Reserves stock again for a payment that arrived after expiration: first at the original center, then wherever the
 * sourcing engine suggests. When nothing is left, the order is escalated for a refund or a backorder.
 */
public final class LatePaymentService implements RecoverLatePaymentsUseCase {
    private static final int RESUME_BATCH = 100;

    private final TransactionPort transactions;
    private final ReservationRepositoryPort reservations;
    private final InventoryPort inventory;
    private final OutboxPort outbox;
    private final LatePaymentSagaRepositoryPort sagas;
    private final SourcingPort sourcing;
    private final CenterDirectoryPort centers;
    private final ClockPort clock;
    private final MetricsPort metrics;
    private final ReservationSettings settings;

    public LatePaymentService(TransactionPort transactions, ReservationRepositoryPort reservations,
                              InventoryPort inventory, OutboxPort outbox, LatePaymentSagaRepositoryPort sagas,
                              SourcingPort sourcing, CenterDirectoryPort centers, ClockPort clock,
                              MetricsPort metrics, ReservationSettings settings) {
        this.transactions = transactions;
        this.reservations = reservations;
        this.inventory = inventory;
        this.outbox = outbox;
        this.sagas = sagas;
        this.sourcing = sourcing;
        this.centers = centers;
        this.clock = clock;
        this.metrics = metrics;
        this.settings = settings;
    }

    /** Records the recovery in the caller's transaction, which must hold the lock on the group. */
    void start(PaymentCommand command, ReservationGroup expired) {
        if (!sagas.existsForGroup(expired.id())) {
            sagas.insert(LatePaymentSaga.start(command.event().eventId(), expired.id(), command.orderId(),
                    command.paymentId(), command.event().correlationId(), clock.now()));
        }
    }

    @Override
    public int resumePending() {
        int finished = 0;
        for (UUID id : sagas.findPendingLatePayments(settings.sagaResumeDelay(), RESUME_BATCH)) {
            try {
                resume(id);
                finished++;
            } catch (TransientFailureException e) {
                // The attempt is recorded on the saga; it is retried on a later run until attempts are exhausted.
            }
        }
        return finished;
    }

    /** Does nothing when the saga does not exist or is finished. Must run outside a transaction. */
    void resume(UUID sagaId) {
        var pending = sagas.findLatePayment(sagaId).filter(LatePaymentSaga::isPending);
        if (pending.isEmpty()) {
            return;
        }
        LatePaymentSaga saga = pending.get();
        // The SKU order matches checkout, so both lock stock rows in the same order.
        List<Reservation> expired = reservations.findByGroup(saga.groupId()).stream()
                .filter(r -> r.status() == ReservationStatus.EXPIRED)
                .sorted(Comparator.comparing(Reservation::sku)).toList();
        CenterId original = expired.getFirst().centerId();
        if (centers.activeCenters().containsKey(original) && finishedAt(original, sagaId, expired)) {
            return;
        }
        for (CenterId center : rankCandidates(saga, expired)) {
            if (finishedAt(center, sagaId, expired)) {
                return;
            }
        }
        finish(sagaId, saga.failed("out of stock", clock.now()), expired, FulfillmentException.Reason.LATE_PAYMENT_OOS);
        metrics.latePayment(LatePaymentOutcome.OUT_OF_STOCK);
    }

    /** Records a sourcing outage on the saga, which escalates the order once the attempts run out, and rethrows it. */
    private List<CenterId> rankCandidates(LatePaymentSaga saga, List<Reservation> expired) {
        var lines = expired.stream().map(r -> new SourcingPort.Line(r.sku(), r.quantity())).toList();
        try {
            return sourcing.rankCandidates(new SourcingPort.Request(lines, expired.getFirst().destination(), Set.of(),
                    saga.orderId(), saga.correlationId()));
        } catch (SourcingUnavailableException e) {
            finish(saga.id(), saga.attemptFailed(String.valueOf(e.getMessage()), settings.maxResourcingAttempts(),
                    clock.now()), expired, FulfillmentException.Reason.SOURCING_UNAVAILABLE);
            metrics.latePayment(LatePaymentOutcome.UNAVAILABLE);
            throw e;
        }
    }

    /** Stores the outcome of an attempt, and escalates the order if that outcome is final. */
    private void finish(UUID sagaId, LatePaymentSaga outcome, List<Reservation> expired,
                        FulfillmentException.Reason reason) {
        transactions.inTransaction(() -> {
            if (sagas.lockLatePayment(sagaId).filter(LatePaymentSaga::isPending).isPresent()) {
                sagas.update(outcome);
                if (!outcome.isPending()) {
                    for (Reservation line : expired) {
                        outbox.append(new FulfillmentException(outcome.orderId(), line.sku(), line.quantity(),
                                line.centerId(), reason), trace(outcome));
                    }
                }
            }
            return true;
        });
    }

    private boolean finishedAt(CenterId center, UUID sagaId, List<Reservation> expired) {
        boolean reserved;
        try {
            reserved = transactions.inTransaction(() -> reserveAt(center, sagaId, expired));
        } catch (AllocationConflict e) {
            return false;
        }
        if (reserved) {
            metrics.latePayment(LatePaymentOutcome.RECOVERED);
        }
        return true;
    }

    /** False when a concurrent run already finished the saga. */
    private boolean reserveAt(CenterId center, UUID sagaId, List<Reservation> expired) {
        var locked = sagas.lockLatePayment(sagaId).filter(LatePaymentSaga::isPending);
        if (locked.isEmpty()) {
            return false;
        }
        LatePaymentSaga saga = locked.get();
        Instant now = clock.now();
        var trace = trace(saga);
        List<OrderReadyForPicking.Item> items = new ArrayList<>();
        for (Reservation line : expired) {
            var position = inventory.tryReserve(line.sku(), center, line.quantity()).orElseThrow(AllocationConflict::new);
            Reservation hard = line.reservedAgainAt(center, saga.orderId(), now);
            reservations.insert(hard);
            outbox.append(new ReservationConfirmed(hard), trace);
            outbox.append(new AtpChanged(position), trace);
            items.add(new OrderReadyForPicking.Item(hard.id(), hard.sku(), hard.quantity()));
        }
        sagas.update(saga.reserved(now));
        outbox.append(new OrderReadyForPicking(saga.orderId(), saga.groupId(), center, items), trace);
        return true;
    }

    private static Trace trace(LatePaymentSaga saga) {
        return new Trace(saga.correlationId(), saga.id());
    }
}
