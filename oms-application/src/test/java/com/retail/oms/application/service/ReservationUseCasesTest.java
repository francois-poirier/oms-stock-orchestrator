package com.retail.oms.application.service;

import com.retail.oms.application.exception.SourcingUnavailableException;
import com.retail.oms.application.port.in.CancelReservationUseCase;
import com.retail.oms.application.port.in.ConfirmShipmentUseCase;
import com.retail.oms.application.port.in.ConfirmReservationUseCase.Outcome;
import com.retail.oms.application.port.in.ConfirmReservationUseCase.PaymentCommand;
import com.retail.oms.application.port.in.CreateReservationUseCase.Command;
import com.retail.oms.application.port.in.CreateReservationUseCase.Line;
import com.retail.oms.application.model.EventMetadata;
import com.retail.oms.application.port.in.HandleShortPickUseCase.ShortPickCommand;
import com.retail.oms.domain.event.DomainEvent.*;
import com.retail.oms.domain.exception.*;
import com.retail.oms.domain.model.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ReservationUseCasesTest {
    private static final CenterId MADRID = new CenterId("MADRID");
    private static final CenterId CENTRAL = new CenterId("CENTRAL");

    private final InMemoryOms oms = new InMemoryOms();
    private final CreateReservationService create =
            new CreateReservationService(oms, oms, oms, oms, oms, oms, oms, oms, oms.settings);
    private final LatePaymentService latePayments =
            new LatePaymentService(oms, oms, oms, oms, oms, oms, oms, oms, oms, oms.settings);
    private final ReservationLifecycleService lifecycle =
            new ReservationLifecycleService(oms, oms, oms, oms, oms, oms, oms, oms, oms.settings, latePayments);
    private final ShipmentService shipments = new ShipmentService(oms, oms, oms, oms, oms, oms);
    private final ShortPickService shortPicks =
            new ShortPickService(oms, oms, oms, oms, oms, oms, oms, oms, oms, oms.settings);

    @BeforeEach
    void stock() {
        oms.stock("A", "MADRID", 5);
        oms.stock("B", "MADRID", 5);
        oms.stock("A", "CENTRAL", 5);
        oms.stock("B", "CENTRAL", 5);
        oms.ranking = List.of(MADRID, CENTRAL);
    }

    private static Command command(String key, String order, Line... lines) {
        return new Command(key, order, "cart-1", List.of(lines), new Destination("ES", "28001"), "corr");
    }

    private static Line line(String sku, long quantity) {
        return new Line(new Sku(sku), new Quantity(quantity));
    }

    private static EventMetadata event() {
        return new EventMetadata(UUID.randomUUID(), "Test", "corr");
    }

    private static PaymentCommand payment(String order) {
        return new PaymentCommand(event(), order, null, "pay-1");
    }

    private ReservationStatus statusOf(ReservationGroup group) {
        return lifecycle.get(group.id()).lines().getFirst().status();
    }

    @Nested
    class Creating {
        @Test
        void reservesStockAndPublishesEvents() {
            var result = create.create(command("k", "o", line("A", 2)));

            assertThat(result.replayed()).isFalse();
            var reserved = result.group().representative();
            assertThat(reserved.status()).isEqualTo(ReservationStatus.SOFT);
            assertThat(reserved.centerId()).isEqualTo(MADRID);
            assertThat(reserved.expiresAt()).isEqualTo(oms.now.plus(Duration.ofMinutes(15)));
            assertThat(oms.position("A", "MADRID").reserved()).isEqualTo(2);
            assertThat(oms.events(StockReserved.class)).hasSize(1);
            assertThat(oms.events(AtpChanged.class)).singleElement()
                    .satisfies(e -> assertThat(e.position().availableToPromise()).isEqualTo(3));
        }

        @Test
        void fallsBackToTheNextCenterWithoutLeavingAPartialAllocation() {
            oms.stock("B", "MADRID", 0);
            var group = create.create(command("k", "o", line("A", 1), line("B", 1))).group();

            assertThat(group.lines()).extracting(Reservation::centerId).containsOnly(CENTRAL);
            assertThat(oms.position("A", "MADRID").reserved()).isZero();
            assertThat(oms.events(StockReserved.class)).hasSize(2);
        }

        @Test
        void isAllOrNothing() {
            assertThatThrownBy(() -> create.create(command("k", "o", line("A", 1), line("B", 99))))
                    .isInstanceOf(InsufficientStockException.class);
            assertThat(oms.reservations).isEmpty();
            assertThat(oms.events).isEmpty();
            assertThat(oms.position("A", "MADRID").reserved()).isZero();
        }

        @Test
        void replaysAnIdenticalRequestAndRejectsADifferentOne() {
            var first = create.create(command("k", "o", line("A", 1)));
            var second = create.create(command("k", "o", line("A", 1)));

            assertThat(second.replayed()).isTrue();
            assertThat(second.group().id()).isEqualTo(first.group().id());
            assertThat(oms.position("A", "MADRID").reserved()).isEqualTo(1);
            assertThatThrownBy(() -> create.create(command("k", "o", line("A", 2))))
                    .isInstanceOf(IdempotencyKeyReusedException.class);
        }

        @Test
        void aFailedAttemptDoesNotBurnTheKey() {
            oms.sourcingDown = true;
            assertThatThrownBy(() -> create.create(command("k", "o", line("A", 1))))
                    .isInstanceOf(SourcingUnavailableException.class);
            oms.sourcingDown = false;
            assertThat(create.create(command("k", "o", line("A", 1))).replayed()).isFalse();
        }

        @Test
        void rejectsUnknownSkusAndDuplicateLines() {
            assertThatThrownBy(() -> create.create(command("k", "o", line("NOPE", 1))))
                    .isInstanceOf(UnknownSkuException.class);
            assertThatThrownBy(() -> command("k", "o", line("A", 1), line("A", 2)))
                    .isInstanceOf(InvalidValueException.class);
        }
    }

    @Nested
    class Paying {
        @Test
        void confirmsOnceAndProducesOnePickingInstruction() {
            var group = create.create(command("k", "o", line("A", 1), line("B", 1))).group();
            var payment = payment("o");

            assertThat(lifecycle.confirm(payment)).isEqualTo(Outcome.CONFIRMED);
            assertThat(lifecycle.confirm(payment)).isEqualTo(Outcome.DUPLICATE_EVENT);
            assertThat(lifecycle.confirm(payment("o"))).isEqualTo(Outcome.ALREADY_CONFIRMED);

            assertThat(lifecycle.get(group.id()).lines()).allSatisfy(l -> {
                assertThat(l.status()).isEqualTo(ReservationStatus.HARD);
                assertThat(l.expiresAt()).isNull();
            });
            assertThat(oms.events(OrderReadyForPicking.class)).singleElement()
                    .satisfies(e -> assertThat(e.items()).hasSize(2));
        }

        @Test
        void confirmsOnlyTheNewestCheckoutOfAnOrder() {
            var older = create.create(command("k1", "o", line("A", 1))).group();
            oms.now = oms.now.plusSeconds(1);
            var newer = create.create(command("k2", "o", line("A", 1))).group();

            lifecycle.confirm(payment("o"));

            assertThat(statusOf(older)).isEqualTo(ReservationStatus.SOFT);
            assertThat(statusOf(newer)).isEqualTo(ReservationStatus.HARD);
        }

        @Test
        void rejectionReleasesTheStockOnce() {
            var group = create.create(command("k", "o", line("A", 2))).group();
            lifecycle.reject(payment("o"));
            lifecycle.reject(payment("o"));

            assertThat(statusOf(group)).isEqualTo(ReservationStatus.CANCELLED);
            assertThat(oms.position("A", "MADRID").reserved()).isZero();
            assertThat(oms.events(StockReleased.class)).hasSize(1);
        }

        @Test
        void unknownOrderFailsWithoutMarkingTheEventProcessed() {
            assertThatThrownBy(() -> lifecycle.confirm(payment("ghost"))).isInstanceOf(ReservationNotFoundException.class);
            assertThat(oms.processed).isEmpty();
        }
    }

    @Nested
    class PayingLate {
        private ReservationGroup expired(Line... lines) {
            var group = create.create(command("k", "o", lines)).group();
            oms.now = oms.now.plus(Duration.ofMinutes(16));
            lifecycle.expireBatch();
            return group;
        }

        private void sellOut(String center) {
            oms.stock("A", center, 0);
        }

        private FulfillmentException.Reason escalation() {
            assertThat(oms.events(FulfillmentException.class)).hasSize(1);
            return oms.events(FulfillmentException.class).getFirst().reason();
        }

        @Test
        void reservesAgainAtTheOriginalCenterWithoutAskingSourcing() {
            var group = expired(line("A", 2), line("B", 1));
            oms.sourcingRequests.clear();

            assertThat(lifecycle.confirm(payment("o"))).isEqualTo(Outcome.LATE_PAYMENT);
            assertThat(lifecycle.confirm(payment("o"))).isEqualTo(Outcome.ALREADY_CONFIRMED);

            var hard = lifecycle.get(group.id()).linesIn(ReservationStatus.HARD);
            assertThat(hard).hasSize(2).allSatisfy(l -> {
                assertThat(l.centerId()).isEqualTo(MADRID);
                assertThat(l.originalReservationId()).isNotNull();
            });
            assertThat(oms.sourcingRequests).isEmpty();
            assertThat(oms.position("A", "MADRID").reserved()).isEqualTo(2);
            assertThat(oms.events(OrderReadyForPicking.class)).hasSize(1);
            assertThat(oms.latePayments.values()).singleElement()
                    .satisfies(s -> assertThat(s.paymentId()).isEqualTo("pay-1"));
        }

        @Test
        void movesToAnotherCenterWhenTheOriginalOneSoldOut() {
            var group = expired(line("A", 2));
            sellOut("MADRID");
            lifecycle.confirm(payment("o"));
            assertThat(lifecycle.get(group.id()).representative().centerId()).isEqualTo(CENTRAL);
        }

        @Test
        void escalatesOnceWhenNothingIsLeft() {
            expired(line("A", 2));
            sellOut("MADRID");
            sellOut("CENTRAL");
            var payment = payment("o");
            lifecycle.confirm(payment);
            lifecycle.confirm(payment);
            lifecycle.confirm(payment("o"));
            assertThat(escalation()).isEqualTo(FulfillmentException.Reason.LATE_PAYMENT_OOS);
            assertThat(oms.events(OrderReadyForPicking.class)).isEmpty();
        }

        @Test
        void resumesAfterASourcingOutage() {
            expired(line("A", 2));
            sellOut("MADRID");
            oms.sourcingDown = true;
            assertThatThrownBy(() -> lifecycle.confirm(payment("o"))).isInstanceOf(SourcingUnavailableException.class);
            oms.sourcingDown = false;
            assertThat(latePayments.resumePending()).isEqualTo(1);
            assertThat(oms.position("A", "CENTRAL").reserved()).isEqualTo(2);
        }

        @Test
        void escalatesWhenSourcingStaysDown() {
            expired(line("A", 2));
            sellOut("MADRID");
            oms.sourcingDown = true;
            var payment = payment("o");
            for (int i = 0; i < 3; i++) {
                assertThatThrownBy(() -> lifecycle.confirm(payment)).isInstanceOf(SourcingUnavailableException.class);
            }
            lifecycle.confirm(payment);
            assertThat(escalation()).isEqualTo(FulfillmentException.Reason.SOURCING_UNAVAILABLE);
        }

        @Test
        void neverRevivesACancelledCheckout() {
            var group = create.create(command("k", "o", line("A", 1))).group();
            lifecycle.cancel(new CancelReservationUseCase.Command(group.id(), "c", "corr"));
            lifecycle.confirm(payment("o"));
            assertThat(escalation()).isEqualTo(FulfillmentException.Reason.LATE_PAYMENT);
            assertThat(oms.position("A", "MADRID").reserved()).isZero();
        }
    }

    @Nested
    class Shipping {
        private ReservationGroup confirmed() {
            var group = create.create(command("k", "o", line("A", 2))).group();
            lifecycle.confirm(payment("o"));
            return group;
        }

        private ConfirmShipmentUseCase.ShipmentCommand shipment(long quantity) {
            return new ConfirmShipmentUseCase.ShipmentCommand(event(), "o", new Sku("A"), MADRID,
                    new Quantity(quantity), 7);
        }

        @Test
        void endsTheReservationOnceWithoutChangingAtp() {
            var group = confirmed();
            shipments.confirmShipment(shipment(2));
            shipments.confirmShipment(shipment(2)); // reported again under another event id

            assertThat(statusOf(group)).isEqualTo(ReservationStatus.FULFILLED);
            assertThat(oms.position("A", "MADRID").reserved()).isZero();
            assertThat(oms.position("A", "MADRID").availableToPromise()).isEqualTo(3);
            assertThat(oms.events(ReservationFulfilled.class)).hasSize(1);
            assertThat(lifecycle.confirm(payment("o"))).isEqualTo(Outcome.ALREADY_CONFIRMED);
        }

        @Test
        void rejectsShipmentsThatDoNotMatchAReservation() {
            assertThatThrownBy(() -> shipments.confirmShipment(shipment(2)))
                    .isInstanceOf(ReservationNotFoundException.class);
            confirmed();
            assertThatThrownBy(() -> shipments.confirmShipment(shipment(1))).isInstanceOf(InvalidValueException.class);
        }

        @Test
        void releasesAndEscalatesAllocationsNobodyShipped() {
            var group = confirmed();
            oms.now = oms.now.plus(Duration.ofDays(13));
            assertThat(lifecycle.timeOutStaleAllocations().expired()).isZero();
            oms.now = oms.now.plus(Duration.ofDays(2));
            assertThat(lifecycle.timeOutStaleAllocations().expired()).isEqualTo(1);

            assertThat(statusOf(group)).isEqualTo(ReservationStatus.ALLOCATION_TIMED_OUT);
            assertThat(oms.position("A", "MADRID").reserved()).isZero();
            assertThat(oms.events(FulfillmentException.class)).singleElement().satisfies(e ->
                    assertThat(e.reason()).isEqualTo(FulfillmentException.Reason.ALLOCATION_TIMEOUT));
            // A repeated payment must not reserve stock again for an order that was already paid.
            assertThat(lifecycle.confirm(payment("o"))).isEqualTo(Outcome.ALREADY_CONFIRMED);
        }
    }

    @Nested
    class Releasing {
        @Test
        void expiresOnlyOverdueSoftReservations() {
            var overdue = create.create(command("k1", "o1", line("A", 2))).group();
            var paid = create.create(command("k2", "o2", line("A", 1))).group();
            lifecycle.confirm(payment("o2"));
            oms.now = oms.now.plus(Duration.ofMinutes(16));
            var fresh = create.create(command("k3", "o3", line("A", 1))).group();

            assertThat(lifecycle.expireBatch().expired()).isEqualTo(1);
            assertThat(lifecycle.expireBatch().expired()).isZero();

            assertThat(statusOf(overdue)).isEqualTo(ReservationStatus.EXPIRED);
            assertThat(statusOf(paid)).isEqualTo(ReservationStatus.HARD);
            assertThat(statusOf(fresh)).isEqualTo(ReservationStatus.SOFT);
            assertThat(oms.position("A", "MADRID").reserved()).isEqualTo(2);
        }

        @Test
        void oneFailingCheckoutDoesNotBlockTheOthers() {
            var bad = create.create(command("k1", "o1", line("A", 1))).group();
            var good = create.create(command("k2", "o2", line("A", 1))).group();
            oms.now = oms.now.plus(Duration.ofMinutes(16));
            oms.poisonedGroup = bad.id();

            var result = lifecycle.expireBatch();

            assertThat(result.expired()).isEqualTo(1);
            assertThat(result.failures()).singleElement().satisfies(f -> assertThat(f.reservationId()).isEqualTo(bad.id()));
            assertThat(statusOf(good)).isEqualTo(ReservationStatus.EXPIRED);
        }

        @Test
        void cancellationReleasesOnceEvenWithDifferentKeys() {
            var group = create.create(command("k", "o", line("A", 2))).group();
            lifecycle.cancel(new CancelReservationUseCase.Command(group.id(), "c1", "corr"));
            lifecycle.cancel(new CancelReservationUseCase.Command(group.id(), "c1", "corr"));
            lifecycle.cancel(new CancelReservationUseCase.Command(group.id(), "c2", "corr"));

            assertThat(oms.position("A", "MADRID").reserved()).isZero();
            assertThat(oms.events(StockReleased.class)).hasSize(1);
        }
    }

    @Nested
    class ShortPicking {
        private ReservationGroup confirmed() {
            var group = create.create(command("k", "o", line("A", 2))).group();
            lifecycle.confirm(payment("o"));
            return group;
        }

        private ShortPickCommand shortPick(CenterId center) {
            return new ShortPickCommand(event(), "o", new Sku("A"), new Quantity(1), center);
        }

        @Test
        void quarantinesTheFailedCenterAndReassigns() {
            var group = confirmed();
            var command = shortPick(MADRID);
            shortPicks.handle(command);
            shortPicks.handle(command);
            shortPicks.handle(shortPick(MADRID)); // same incident reported under another event id

            var lines = lifecycle.get(group.id()).lines();
            assertThat(lines).extracting(Reservation::status)
                    .containsExactly(ReservationStatus.CANCELLED_SHORT_PICK, ReservationStatus.HARD);
            assertThat(lines.get(1).centerId()).isEqualTo(CENTRAL);
            assertThat(lines.get(1).originalReservationId()).isEqualTo(lines.get(0).id());
            // Four of five units would remain sellable, so only the missing one is quarantined.
            assertThat(oms.position("A", "MADRID").quarantine()).isFalse();
            assertThat(oms.position("A", "MADRID").availableToPromise()).isEqualTo(4);
            assertThat(oms.position("A", "MADRID").reserved()).isZero();
            assertThat(oms.events(CycleCountRequested.class)).singleElement()
                    .satisfies(e -> assertThat(e.blocked()).isFalse());
            assertThat(oms.position("A", "CENTRAL").reserved()).isEqualTo(2);
            assertThat(oms.events(OrderReassigned.class)).hasSize(1);
        }

        @Test
        void blocksTheWholeBalanceWhenLittleStockRemains() {
            oms.stock("A", "MADRID", 3);
            confirmed();
            shortPicks.handle(shortPick(MADRID));
            assertThat(oms.position("A", "MADRID").availableToPromise()).isZero();
            assertThat(oms.events(CycleCountRequested.class)).singleElement()
                    .satisfies(e -> assertThat(e.blocked()).isTrue());
        }

        @Test
        void excludesEveryCenterThatAlreadyFailed() {
            confirmed();
            shortPicks.handle(shortPick(MADRID));
            shortPicks.handle(shortPick(CENTRAL));

            assertThat(oms.sourcingRequests.getLast().excludedCenters()).containsExactlyInAnyOrder(MADRID, CENTRAL);
            assertThat(oms.events(FulfillmentException.class)).singleElement().satisfies(e ->
                    assertThat(e.reason()).isEqualTo(FulfillmentException.Reason.NO_ALTERNATIVE_CENTER));
        }

        @Test
        void aRedeliveredEventResumesTheSagaInsteadOfBeingDropped() {
            confirmed();
            var command = shortPick(MADRID);
            oms.sourcingDown = true;
            assertThatThrownBy(() -> shortPicks.handle(command)).isInstanceOf(SourcingUnavailableException.class);
            assertThat(oms.position("A", "MADRID").quarantined()).isEqualTo(1);

            oms.sourcingDown = false;
            shortPicks.handle(command);
            assertThat(oms.events(OrderReassigned.class)).hasSize(1);
        }

        @Test
        void theRecoveryJobFinishesPendingSagas() {
            confirmed();
            oms.sourcingDown = true;
            assertThatThrownBy(() -> shortPicks.handle(shortPick(MADRID))).isInstanceOf(SourcingUnavailableException.class);
            oms.sourcingDown = false;

            assertThat(shortPicks.resumePending()).isEqualTo(1);
            assertThat(oms.events(OrderReassigned.class)).hasSize(1);
        }

        @Test
        void givesUpAfterTheConfiguredAttempts() {
            confirmed();
            var command = shortPick(MADRID);
            oms.sourcingDown = true;
            for (int i = 0; i < 2; i++) {
                assertThatThrownBy(() -> shortPicks.handle(command)).isInstanceOf(SourcingUnavailableException.class);
            }
            shortPicks.handle(command);

            assertThat(oms.sagas.values()).singleElement()
                    .satisfies(s -> assertThat(s.state()).isEqualTo(FulfillmentSaga.State.FAILED));
            assertThat(oms.events(FulfillmentException.class)).singleElement().satisfies(e ->
                    assertThat(e.reason()).isEqualTo(FulfillmentException.Reason.SOURCING_UNAVAILABLE));
        }
    }
}
