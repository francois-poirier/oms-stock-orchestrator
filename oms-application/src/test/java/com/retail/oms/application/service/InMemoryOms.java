package com.retail.oms.application.service;

import com.retail.oms.application.exception.SourcingUnavailableException;
import com.retail.oms.application.model.EventMetadata;
import com.retail.oms.application.port.out.*;
import com.retail.oms.domain.event.DomainEvent;
import com.retail.oms.domain.model.*;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.function.Supplier;

/** In-memory adapters with real rollback, so use cases can be tested without Spring or a database. */
class InMemoryOms implements TransactionPort, ClockPort, ReservationRepositoryPort, InventoryPort, OutboxPort,
        ProcessedEventPort, IdempotencyPort, SourcingPort, SagaRepositoryPort, LatePaymentSagaRepositoryPort,
        CenterDirectoryPort, MetricsPort {

    private record Key(Sku sku, CenterId center) {
    }

    Instant now = Instant.parse("2026-12-23T12:00:00Z");
    Map<ReservationId, Reservation> reservations = new LinkedHashMap<>();
    Map<Key, StockPosition> stock = new LinkedHashMap<>();
    List<DomainEvent> events = new ArrayList<>();
    Set<UUID> processed = new HashSet<>();
    Map<String, Entry> keys = new HashMap<>();
    Map<UUID, FulfillmentSaga> sagas = new LinkedHashMap<>();
    Map<UUID, LatePaymentSaga> latePayments = new LinkedHashMap<>();

    List<CenterId> ranking = new ArrayList<>();
    final List<Request> sourcingRequests = new ArrayList<>();
    boolean sourcingDown;
    @Nullable ReservationGroupId poisonedGroup;
    private boolean inTransaction;

    final ReservationSettings settings = new ReservationSettings(Duration.ofMinutes(15), 500, Duration.ofHours(24),
            QuarantinePolicy.BY_REMAINING_STOCK, 2, 3, Duration.ZERO, Duration.ofDays(14));

    void stock(String sku, String center, long physical) {
        var key = new Key(new Sku(sku), new CenterId(center));
        stock.put(key, new StockPosition(key.sku, key.center, physical, 0, 0, 0, false, 1, now));
    }

    StockPosition position(String sku, String center) {
        return Objects.requireNonNull(stock.get(new Key(new Sku(sku), new CenterId(center))));
    }

    <E extends DomainEvent> List<E> events(Class<E> type) {
        return events.stream().filter(type::isInstance).map(type::cast).toList();
    }

    @Override
    public <T extends @Nullable Object> T inTransaction(Supplier<T> work) {
        if (inTransaction) {
            throw new AssertionError("unexpected nested transaction");
        }
        var r = new LinkedHashMap<>(reservations);
        var s = new LinkedHashMap<>(stock);
        var e = new ArrayList<>(events);
        var p = new HashSet<>(processed);
        var k = new HashMap<>(keys);
        var g = new LinkedHashMap<>(sagas);
        var l = new LinkedHashMap<>(latePayments);
        inTransaction = true;
        try {
            return work.get();
        } catch (RuntimeException ex) {
            reservations = r;
            stock = s;
            events = e;
            processed = p;
            keys = k;
            sagas = g;
            latePayments = l;
            throw ex;
        } finally {
            inTransaction = false;
        }
    }

    private void requireTransaction() {
        if (!inTransaction) {
            throw new AssertionError("must run inside a transaction");
        }
    }

    @Override
    public Instant now() {
        return now;
    }

    @Override
    public void insert(Reservation reservation) {
        requireTransaction();
        reservations.put(reservation.id(), reservation);
    }

    @Override
    public void update(Reservation reservation) {
        requireTransaction();
        reservations.put(reservation.id(), reservation);
    }

    @Override
    public Optional<Reservation> findById(ReservationId id) {
        return Optional.ofNullable(reservations.get(id));
    }

    @Override
    public List<Reservation> findByGroup(ReservationGroupId groupId) {
        return reservations.values().stream().filter(r -> r.groupId().equals(groupId)).toList();
    }

    @Override
    public List<Reservation> lockByGroup(ReservationGroupId groupId) {
        requireTransaction();
        if (groupId.equals(poisonedGroup)) {
            throw new IllegalStateException("poisoned");
        }
        return findByGroup(groupId);
    }

    @Override
    public List<Reservation> lockByOrder(String orderId) {
        requireTransaction();
        return reservations.values().stream().filter(r -> orderId.equals(r.orderId())).toList();
    }

    @Override
    public List<ExpiredReservation> findExpired(int limit) {
        return reservations.values().stream()
                .filter(r -> r.status() == ReservationStatus.SOFT && r.isPastDeadline(now)).limit(limit)
                .map(r -> new ExpiredReservation(r.id(), r.groupId())).toList();
    }

    @Override
    public List<ExpiredReservation> findStaleHard(Duration age, int limit) {
        return reservations.values().stream()
                .filter(r -> r.status() == ReservationStatus.HARD && r.updatedAt().plus(age).isBefore(now)).limit(limit)
                .map(r -> new ExpiredReservation(r.id(), r.groupId())).toList();
    }

    @Override
    public void insert(LatePaymentSaga saga) {
        requireTransaction();
        latePayments.put(saga.id(), saga);
    }

    @Override
    public void update(LatePaymentSaga saga) {
        requireTransaction();
        latePayments.put(saga.id(), saga);
    }

    @Override
    public boolean existsForGroup(ReservationGroupId groupId) {
        return latePayments.values().stream().anyMatch(s -> s.groupId().equals(groupId));
    }

    @Override
    public Optional<LatePaymentSaga> findLatePayment(UUID id) {
        return Optional.ofNullable(latePayments.get(id));
    }

    @Override
    public Optional<LatePaymentSaga> lockLatePayment(UUID id) {
        requireTransaction();
        return findLatePayment(id);
    }

    @Override
    public List<UUID> findPendingLatePayments(Duration idle, int limit) {
        return latePayments.values().stream().filter(LatePaymentSaga::isPending).map(LatePaymentSaga::id).toList();
    }

    @Override
    public Map<CenterId, FulfillmentCenter> activeCenters() {
        Map<CenterId, FulfillmentCenter> centers = new HashMap<>();
        stock.keySet().forEach(k -> centers.put(k.center, new FulfillmentCenter(k.center,
                FulfillmentCenter.FulfillmentType.SHIP_FROM_STORE, "ES", "28001", true)));
        return centers;
    }

    @Override
    public boolean skuExists(Sku sku) {
        return stock.keySet().stream().anyMatch(k -> k.sku.equals(sku));
    }

    private StockPosition change(StockPosition p, long physical, long reserved, long quarantined, boolean flag) {
        requireTransaction();
        var updated = new StockPosition(p.sku(), p.centerId(), physical, reserved, quarantined, p.safetyStock(), flag,
                p.version() + 1, now);
        stock.put(new Key(p.sku(), p.centerId()), updated);
        return updated;
    }

    @Override
    public Optional<StockPosition> tryReserve(Sku sku, CenterId centerId, Quantity quantity) {
        return Optional.ofNullable(stock.get(new Key(sku, centerId)))
                .filter(p -> p.availableToPromise() >= quantity.value())
                .map(p -> change(p, p.physical(), p.reserved() + quantity.value(), p.quarantined(), p.quarantine()));
    }

    @Override
    public StockPosition release(Sku sku, CenterId centerId, Quantity quantity) {
        var p = position(sku.value(), centerId.value());
        return change(p, p.physical(), p.reserved() - quantity.value(), p.quarantined(), p.quarantine());
    }

    @Override
    public StockPosition releaseToQuarantine(Sku sku, CenterId centerId, Quantity reserved, Quantity missing,
                                             long blockAtOrBelow) {
        var p = position(sku.value(), centerId.value());
        boolean all = p.physical() - p.reserved() + reserved.value() - p.quarantined() - p.safetyStock()
                - missing.value() <= blockAtOrBelow;
        return change(p, p.physical(), p.reserved() - reserved.value(),
                p.quarantined() + (all ? 0 : missing.value()), all || p.quarantine());
    }

    @Override
    public StockPosition ship(Sku sku, CenterId centerId, Quantity quantity, long sourceVersion) {
        var p = position(sku.value(), centerId.value());
        return change(p, p.physical() - quantity.value(), p.reserved() - quantity.value(), p.quarantined(),
                p.quarantine());
    }

    @Override
    public Optional<StockPosition> setPhysical(Sku sku, CenterId centerId, long physical, @Nullable Long safetyStock,
                                               long sourceVersion) {
        throw new UnsupportedOperationException("covered by PostgreSQL tests");
    }

    @Override
    public Optional<StockPosition> adjust(Sku sku, CenterId centerId, long delta, boolean releaseQuarantine,
                                          long sourceVersion) {
        throw new UnsupportedOperationException("covered by PostgreSQL tests");
    }

    @Override
    public List<StockPosition> findPage(@Nullable StockPosition after, int limit) {
        return stock.values().stream().toList();
    }

    @Override
    public void append(DomainEvent event, Trace trace) {
        requireTransaction();
        events.add(event);
    }

    @Override
    public boolean register(EventMetadata event) {
        requireTransaction();
        return processed.add(event.eventId());
    }

    @Override
    public Optional<Entry> find(String key) {
        return Optional.ofNullable(keys.get(key));
    }

    @Override
    public boolean claim(String key, String operation, String requestHash, Duration timeToLive) {
        requireTransaction();
        return keys.putIfAbsent(key, new Entry(operation, requestHash, null)) == null;
    }

    @Override
    public void complete(String key, String resourceId) {
        var e = Objects.requireNonNull(keys.get(key));
        keys.put(key, new Entry(e.operation(), e.requestHash(), resourceId));
    }

    @Override
    public List<CenterId> rankCandidates(Request request) {
        if (inTransaction) {
            throw new AssertionError("sourcing must not be called inside a transaction");
        }
        sourcingRequests.add(request);
        if (sourcingDown) {
            throw new SourcingUnavailableException("sourcing is down", null);
        }
        return List.copyOf(ranking);
    }

    @Override
    public void insert(FulfillmentSaga saga) {
        requireTransaction();
        sagas.put(saga.id(), saga);
    }

    @Override
    public void update(FulfillmentSaga saga) {
        requireTransaction();
        sagas.put(saga.id(), saga);
    }

    @Override
    public Optional<FulfillmentSaga> find(UUID id) {
        return Optional.ofNullable(sagas.get(id));
    }

    @Override
    public Optional<FulfillmentSaga> lock(UUID id) {
        requireTransaction();
        return find(id);
    }

    @Override
    public List<UUID> findPending(Duration idle, int limit) {
        return sagas.values().stream().filter(FulfillmentSaga::isPending).map(FulfillmentSaga::id).toList();
    }

    @Override
    public void reservationAttempt(ReservationOutcome outcome) {
    }

    @Override
    public void allocationConflict() {
    }

    @Override
    public void latePayment(LatePaymentOutcome outcome) {
    }

    @Override
    public void reservationsExpired(int count) {
    }

    @Override
    public void allocationsTimedOut(int count) {
    }

    @Override
    public void resourcing(ResourcingOutcome outcome) {
    }
}
