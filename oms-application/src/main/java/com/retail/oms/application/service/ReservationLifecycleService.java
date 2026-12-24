package com.retail.oms.application.service;

import com.retail.oms.application.port.in.CancelReservationUseCase;
import com.retail.oms.application.port.in.ConfirmReservationUseCase;
import com.retail.oms.application.port.in.ExpireReservationsUseCase;
import com.retail.oms.application.port.in.GetReservationUseCase;
import com.retail.oms.application.port.in.RejectPaymentUseCase;
import com.retail.oms.application.port.out.ClockPort;
import com.retail.oms.application.port.out.IdempotencyPort;
import com.retail.oms.application.port.out.InventoryPort;
import com.retail.oms.application.port.out.MetricsPort;
import com.retail.oms.application.port.out.MetricsPort.LatePaymentOutcome;
import com.retail.oms.application.port.out.OutboxPort;
import com.retail.oms.application.port.out.OutboxPort.Trace;
import com.retail.oms.application.port.out.ProcessedEventPort;
import com.retail.oms.application.port.out.ReservationRepositoryPort;
import com.retail.oms.application.port.out.ReservationRepositoryPort.ExpiredReservation;
import com.retail.oms.application.port.out.TransactionPort;
import com.retail.oms.domain.event.DomainEvent.FulfillmentException;
import com.retail.oms.domain.event.DomainEvent.OrderReadyForPicking;
import com.retail.oms.domain.event.DomainEvent.ReleaseReason;
import com.retail.oms.domain.event.DomainEvent.ReservationConfirmed;
import com.retail.oms.domain.exception.ReservationNotFoundException;
import com.retail.oms.domain.model.Reservation;
import com.retail.oms.domain.model.ReservationGroup;
import com.retail.oms.domain.model.ReservationGroupId;
import com.retail.oms.domain.model.ReservationStatus;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.ToIntFunction;

/** Everything that happens to an existing reservation except short picks. */
public final class ReservationLifecycleService implements GetReservationUseCase, CancelReservationUseCase,
        ConfirmReservationUseCase, RejectPaymentUseCase, ExpireReservationsUseCase {
    private final TransactionPort transactions;
    private final ReservationRepositoryPort reservations;
    private final OutboxPort outbox;
    private final ProcessedEventPort processedEvents;
    private final ClockPort clock;
    private final MetricsPort metrics;
    private final ReservationSettings settings;
    private final IdempotencyGuard idempotency;
    private final StockReleaser releaser;
    private final LatePaymentService latePayments;

    public ReservationLifecycleService(TransactionPort transactions, ReservationRepositoryPort reservations,
                                       InventoryPort inventory, OutboxPort outbox, ProcessedEventPort processedEvents,
                                       IdempotencyPort idempotency, ClockPort clock, MetricsPort metrics,
                                       ReservationSettings settings, LatePaymentService latePayments) {
        this.transactions = transactions;
        this.reservations = reservations;
        this.outbox = outbox;
        this.processedEvents = processedEvents;
        this.clock = clock;
        this.metrics = metrics;
        this.settings = settings;
        this.latePayments = latePayments;
        this.idempotency = new IdempotencyGuard(idempotency, settings.idempotencyRetention(), "CANCEL_RESERVATION");
        this.releaser = new StockReleaser(reservations, inventory, outbox);
    }

    @Override
    public ReservationGroup get(ReservationGroupId id) {
        return group(id, reservations.findByGroup(id));
    }

    @Override
    public ReservationGroup cancel(CancelReservationUseCase.Command command) {
        var id = command.reservationId();
        String hash = IdempotencyGuard.hash(id);
        return transactions.inTransaction(() -> {
            if (idempotency.claimOrFindPrevious(command.idempotencyKey(), hash).isEmpty()) {
                var active = group(id, reservations.lockByGroup(id)).lines().stream()
                        .filter(l -> l.status().isActive()).toList();
                Instant now = clock.now();
                releaser.release(active, l -> l.cancel(now), ReleaseReason.CANCELLED,
                        new Trace(command.correlationId(), null));
                idempotency.complete(command.idempotencyKey(), id);
            }
            return get(id);
        });
    }

    @Override
    public Outcome confirm(PaymentCommand command) {
        Outcome outcome = transactions.inTransaction(() -> {
            if (!processedEvents.register(command.event())) {
                return Outcome.DUPLICATE_EVENT;
            }
            var groups = lockCandidates(command);
            // A held SOFT reservation is honoured even if its deadline has just passed: the stock is still allocated.
            var soft = ReservationGroup.latestWith(ReservationStatus.SOFT, groups);
            if (soft.isPresent()) {
                confirmLines(soft.get(), command);
                return Outcome.CONFIRMED;
            }
            if (groups.stream().flatMap(g -> g.lines().stream()).anyMatch(l -> l.status().impliesPayment())) {
                return Outcome.ALREADY_CONFIRMED;
            }
            var latest = ReservationGroup.latest(groups);
            if (latest.lines().stream().allMatch(l -> l.status() == ReservationStatus.EXPIRED)) {
                latePayments.start(command, latest);
            } else {
                escalateLatePayment(latest, command);
            }
            return Outcome.LATE_PAYMENT;
        });
        if (outcome == Outcome.LATE_PAYMENT || outcome == Outcome.DUPLICATE_EVENT) {
            // A redelivered event may belong to a recovery that a crash or a failure interrupted.
            latePayments.resume(command.event().eventId());
        }
        return outcome;
    }

    private void confirmLines(ReservationGroup group, PaymentCommand command) {
        Instant now = clock.now();
        var trace = trace(command);
        List<OrderReadyForPicking.Item> items = new ArrayList<>();
        for (Reservation line : group.linesIn(ReservationStatus.SOFT)) {
            Reservation hard = line.confirm(command.orderId(), now);
            reservations.update(hard);
            outbox.append(new ReservationConfirmed(hard), trace);
            items.add(new OrderReadyForPicking.Item(hard.id(), hard.sku(), hard.quantity()));
        }
        outbox.append(new OrderReadyForPicking(command.orderId(), group.id(), group.representative().centerId(), items),
                trace);
    }

    /** A cancelled checkout is not revived by a payment: someone has to decide what the customer gets. */
    private void escalateLatePayment(ReservationGroup cancelled, PaymentCommand command) {
        for (Reservation line : cancelled.lines()) {
            outbox.append(new FulfillmentException(command.orderId(), line.sku(), line.quantity(), null,
                    FulfillmentException.Reason.LATE_PAYMENT), trace(command));
        }
        metrics.latePayment(LatePaymentOutcome.ESCALATED);
    }

    @Override
    public void reject(PaymentCommand command) {
        transactions.inTransaction(() -> {
            if (processedEvents.register(command.event())) {
                Instant now = clock.now();
                ReservationGroup.latestWith(ReservationStatus.SOFT, lockCandidates(command)).ifPresent(group ->
                        releaser.release(group.linesIn(ReservationStatus.SOFT), l -> l.cancel(now),
                                ReleaseReason.PAYMENT_REJECTED, trace(command)));
            }
            return true;
        });
    }

    private List<ReservationGroup> lockCandidates(PaymentCommand command) {
        var lines = command.reservationId() != null
                ? reservations.lockByGroup(command.reservationId())
                : reservations.lockByOrder(command.orderId());
        if (lines.isEmpty()) {
            throw new ReservationNotFoundException("no reservation for order " + command.orderId());
        }
        return ReservationGroup.groupsOf(lines);
    }

    @Override
    public BatchResult expireBatch() {
        var result = processBatch(reservations.findExpired(settings.expiryBatchSize()), this::expireGroup);
        metrics.reservationsExpired(result.expired());
        return result;
    }

    @Override
    public BatchResult timeOutStaleAllocations() {
        var result = processBatch(reservations.findStaleHard(settings.hardAllocationTtl(), settings.expiryBatchSize()),
                this::timeOutGroup);
        metrics.allocationsTimedOut(result.expired());
        return result;
    }

    private BatchResult processBatch(List<ExpiredReservation> batch, ToIntFunction<ReservationGroupId> work) {
        Set<ReservationGroupId> groupIds = new LinkedHashSet<>();
        batch.forEach(r -> groupIds.add(r.groupId()));
        int expired = 0;
        List<Failure> failures = new ArrayList<>();
        for (ReservationGroupId groupId : groupIds) {
            try {
                expired += transactions.inTransaction(() -> work.applyAsInt(groupId));
            } catch (RuntimeException e) {
                failures.add(new Failure(groupId, e));
            }
        }
        return new BatchResult(expired, batch.size() == settings.expiryBatchSize(), failures);
    }

    private int timeOutGroup(ReservationGroupId groupId) {
        var locked = reservations.lockByGroup(groupId);
        Instant now = clock.now();
        var trace = new Trace(UUID.randomUUID().toString(), null);
        var stale = locked.stream().filter(l -> l.status() == ReservationStatus.HARD
                && l.updatedAt().plus(settings.hardAllocationTtl()).isBefore(now)).toList();
        releaser.release(stale, l -> l.timeOut(now), ReleaseReason.ALLOCATION_TIMEOUT, trace);
        for (Reservation line : stale) {
            // An order is always known here: confirming a reservation records it.
            outbox.append(new FulfillmentException(Objects.requireNonNull(line.orderId()), line.sku(), line.quantity(),
                    line.centerId(), FulfillmentException.Reason.ALLOCATION_TIMEOUT), trace);
        }
        return stale.size();
    }

    private int expireGroup(ReservationGroupId groupId) {
        // Re-check under the lock: a payment or another worker may have won the race since the batch was selected.
        var locked = reservations.lockByGroup(groupId);
        Instant now = clock.now();
        var due = locked.stream()
                .filter(l -> l.status() == ReservationStatus.SOFT && l.isPastDeadline(now)).toList();
        releaser.release(due, l -> l.expire(now), ReleaseReason.EXPIRED, new Trace(UUID.randomUUID().toString(), null));
        return due.size();
    }

    private static Trace trace(PaymentCommand command) {
        return new Trace(command.event().correlationId(), command.event().eventId());
    }

    private static ReservationGroup group(ReservationGroupId id, List<Reservation> lines) {
        if (lines.isEmpty()) {
            throw new ReservationNotFoundException("reservation " + id + " does not exist");
        }
        return new ReservationGroup(id, lines);
    }
}
