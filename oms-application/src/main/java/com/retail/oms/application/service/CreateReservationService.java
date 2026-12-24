package com.retail.oms.application.service;

import com.retail.oms.application.exception.SourcingUnavailableException;
import com.retail.oms.application.port.in.CreateReservationUseCase;
import com.retail.oms.application.port.out.ClockPort;
import com.retail.oms.application.port.out.IdempotencyPort;
import com.retail.oms.application.port.out.InventoryPort;
import com.retail.oms.application.port.out.MetricsPort;
import com.retail.oms.application.port.out.MetricsPort.ReservationOutcome;
import com.retail.oms.application.port.out.OutboxPort;
import com.retail.oms.application.port.out.OutboxPort.Trace;
import com.retail.oms.application.port.out.ReservationRepositoryPort;
import com.retail.oms.application.port.out.SourcingPort;
import com.retail.oms.application.port.out.TransactionPort;
import com.retail.oms.domain.event.DomainEvent.AtpChanged;
import com.retail.oms.domain.event.DomainEvent.StockReserved;
import com.retail.oms.domain.exception.InsufficientStockException;
import com.retail.oms.domain.exception.UnknownSkuException;
import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.Reservation;
import com.retail.oms.domain.model.ReservationGroup;
import com.retail.oms.domain.model.ReservationGroupId;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;

public final class CreateReservationService implements CreateReservationUseCase {
    private final TransactionPort transactions;
    private final ReservationRepositoryPort reservations;
    private final InventoryPort inventory;
    private final OutboxPort outbox;
    private final SourcingPort sourcing;
    private final ClockPort clock;
    private final MetricsPort metrics;
    private final ReservationSettings settings;
    private final IdempotencyGuard idempotency;

    public CreateReservationService(TransactionPort transactions, ReservationRepositoryPort reservations,
                                    InventoryPort inventory, OutboxPort outbox, IdempotencyPort idempotency,
                                    SourcingPort sourcing, ClockPort clock, MetricsPort metrics,
                                    ReservationSettings settings) {
        this.transactions = transactions;
        this.reservations = reservations;
        this.inventory = inventory;
        this.outbox = outbox;
        this.sourcing = sourcing;
        this.clock = clock;
        this.metrics = metrics;
        this.settings = settings;
        this.idempotency = new IdempotencyGuard(idempotency, settings.idempotencyRetention(), "CREATE_RESERVATION");
    }

    @Override
    public Result create(Command command) {
        // Arrays.asList tolerates the optional order and cart references.
        String hash = IdempotencyGuard.hash(
                Arrays.asList(command.orderId(), command.cartId(), command.lines(), command.destination()));

        Optional<ReservationGroup> previous = transactions.inTransaction(() -> {
            var found = idempotency.findPrevious(command.idempotencyKey(), hash).map(this::load);
            if (found.isEmpty()) {
                requireKnownSkus(command);
            }
            return found;
        });
        if (previous.isPresent()) {
            return replayed(previous.get());
        }

        for (CenterId center : rankCandidates(command)) {
            try {
                Result result = transactions.inTransaction(() -> allocate(command, hash, center));
                if (result.replayed()) {
                    return replayed(result.group());
                }
                metrics.reservationAttempt(ReservationOutcome.CREATED);
                return result;
            } catch (AllocationConflict e) {
                metrics.allocationConflict();
            }
        }
        metrics.reservationAttempt(ReservationOutcome.OUT_OF_STOCK);
        throw new InsufficientStockException("The requested quantity is no longer available.");
    }

    private void requireKnownSkus(Command command) {
        for (Line line : command.lines()) {
            if (!inventory.skuExists(line.sku())) {
                throw new UnknownSkuException("Unknown SKU " + line.sku().value());
            }
        }
    }

    private List<CenterId> rankCandidates(Command command) {
        var lines = command.lines().stream().map(l -> new SourcingPort.Line(l.sku(), l.quantity())).toList();
        try {
            return sourcing.rankCandidates(new SourcingPort.Request(lines, command.destination(), Set.of(),
                    command.orderId(), command.correlationId()));
        } catch (SourcingUnavailableException e) {
            metrics.reservationAttempt(ReservationOutcome.SOURCING_UNAVAILABLE);
            throw e;
        }
    }

    private Result allocate(Command command, String hash, CenterId center) {
        var winner = idempotency.claimOrFindPrevious(command.idempotencyKey(), hash);
        if (winner.isPresent()) {
            return new Result(load(winner.get()), true);
        }
        Instant now = clock.now();
        var trace = new Trace(command.correlationId(), null);
        var groupId = ReservationGroupId.random();
        List<Reservation> created = new ArrayList<>();
        for (Line line : command.lines()) {
            var position = inventory.tryReserve(line.sku(), center, line.quantity()).orElseThrow(AllocationConflict::new);
            var reservation = Reservation.soft(groupId, command.orderId(), command.cartId(), line.sku(), center,
                    line.quantity(), command.destination(), now, settings.softTtl());
            reservations.insert(reservation);
            outbox.append(new StockReserved(reservation), trace);
            outbox.append(new AtpChanged(position), trace);
            created.add(reservation);
        }
        idempotency.complete(command.idempotencyKey(), groupId);
        return new Result(new ReservationGroup(groupId, created), false);
    }

    private Result replayed(ReservationGroup group) {
        metrics.reservationAttempt(ReservationOutcome.REPLAYED);
        return new Result(group, true);
    }

    private ReservationGroup load(ReservationGroupId id) {
        return new ReservationGroup(id, reservations.findByGroup(id));
    }
}
