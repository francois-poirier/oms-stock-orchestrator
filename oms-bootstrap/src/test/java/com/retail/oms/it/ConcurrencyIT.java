package com.retail.oms.it;

import com.retail.oms.application.model.EventMetadata;
import com.retail.oms.application.port.in.CancelReservationUseCase;
import com.retail.oms.application.port.in.ConfirmReservationUseCase;
import com.retail.oms.application.port.in.ConfirmReservationUseCase.PaymentCommand;
import com.retail.oms.application.port.in.CreateReservationUseCase;
import com.retail.oms.application.port.in.ExpireReservationsUseCase;
import com.retail.oms.application.port.in.HandleShortPickUseCase;
import com.retail.oms.application.port.in.HandleShortPickUseCase.ShortPickCommand;
import com.retail.oms.application.port.in.UpdateInventoryUseCase;
import com.retail.oms.domain.exception.InsufficientStockException;
import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.Destination;
import com.retail.oms.domain.model.Quantity;
import com.retail.oms.domain.model.Sku;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/** Races from section 19.4 of the technical specification, checked against database state. */
class ConcurrencyIT extends IntegrationTest {
    @Autowired
    private ConfirmReservationUseCase confirmReservation;
    @Autowired
    private CancelReservationUseCase cancelReservation;
    @Autowired
    private ExpireReservationsUseCase expireReservations;
    @Autowired
    private HandleShortPickUseCase handleShortPick;
    @Autowired
    private UpdateInventoryUseCase updateInventory;

    private static EventMetadata event() {
        return new EventMetadata(UUID.randomUUID(), "Test", "corr");
    }

    private boolean tryReserve(String order, String sku) {
        try {
            reserve(order, sku, 1);
            return true;
        } catch (InsufficientStockException e) {
            return false;
        }
    }

    private List<Callable<Boolean>> buyers(int count, String sku) {
        return IntStream.range(0, count).<Callable<Boolean>>mapToObj(i -> () -> tryReserve("order-" + i, sku)).toList();
    }

    @Test
    void onlyOneBuyerGetsTheLastUnit() throws Exception {
        stock("HOT", MADRID, 1);
        assertThat(simultaneously(buyers(100, "HOT"))).filteredOn(won -> won).hasSize(1);
        assertThat(reserved("HOT", MADRID)).isEqualTo(1);
        assertThat(events("StockReserved")).isEqualTo(1);
    }

    @Test
    void aHotSkuSellsExactlyItsStockAcrossCenters() throws Exception {
        stock("HOT", MADRID, 20);
        stock("HOT", CENTRAL, 30);
        assertThat(simultaneously(buyers(200, "HOT"))).filteredOn(won -> won).hasSizeLessThanOrEqualTo(50);
        // A buyer may lose every ranked center to others while stock remains elsewhere, so sell the rest one by one.
        while (tryReserve("late", "HOT")) {
            assertThat(reserved("HOT", MADRID) + reserved("HOT", CENTRAL)).isLessThanOrEqualTo(50);
        }
        assertThat(reserved("HOT", MADRID)).isEqualTo(20);
        assertThat(reserved("HOT", CENTRAL)).isEqualTo(30);
    }

    @Test
    void simultaneousRequestsWithOneKeyReserveOnce() throws Exception {
        stock("A", MADRID, 50);
        var command = new CreateReservationUseCase.Command("same-key", "o", null,
                List.of(new CreateReservationUseCase.Line(new Sku("A"), new Quantity(1))),
                new Destination("ES", "28001"), "corr");
        var results = simultaneously(Collections.<Callable<CreateReservationUseCase.Result>>nCopies(20, () -> createReservation.create(command)));
        assertThat(results).extracting(r -> r.group().id()).containsOnly(results.getFirst().group().id());
        assertThat(results).filteredOn(r -> !r.replayed()).hasSize(1);
        assertThat(reserved("A", MADRID)).isEqualTo(1);
    }

    @Test
    void multiLineCheckoutsInOppositeOrderDoNotDeadlock() throws Exception {
        stock("A", MADRID, 100);
        stock("B", MADRID, 100);
        var a = new CreateReservationUseCase.Line(new Sku("A"), new Quantity(1));
        var b = new CreateReservationUseCase.Line(new Sku("B"), new Quantity(1));
        List<Callable<Object>> tasks = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            var lines = i % 2 == 0 ? List.of(a, b) : List.of(b, a);
            var command = new CreateReservationUseCase.Command("k" + i, "o" + i, null, lines,
                    new Destination("ES", "28001"), "corr");
            tasks.add(() -> createReservation.create(command));
        }
        simultaneously(tasks);
        assertThat(reserved("A", MADRID)).isEqualTo(40);
        assertThat(reserved("B", MADRID)).isEqualTo(40);
    }

    @RepeatedTest(10)
    void paymentRacingExpirationHasOneWinner() throws Exception {
        stock("A", MADRID, 5);
        var group = reserve("o", "A", 2);
        passDeadline(group);
        simultaneously(List.<Callable<Object>>of(
                () -> confirmReservation.confirm(new PaymentCommand(event(), "o", null, null)),
                () -> expireReservations.expireBatch(),
                () -> expireReservations.expireBatch()));
        // Whoever wins, the customer who paid ends up with exactly one confirmed reservation.
        assertThat(count("SELECT count(*) FROM stock_reservations WHERE status = 'HARD'")).isEqualTo(1);
        assertThat(reserved("A", MADRID)).isEqualTo(2);
        assertThat(events("OrderReadyForPicking")).isEqualTo(1);
        assertThat(events("FulfillmentException")).isZero();
        assertThat(events("StockReleased")).isEqualTo(count("SELECT count(*) FROM late_payment_sagas"));
    }

    @Test
    void repeatedLatePaymentsReserveOnce() throws Exception {
        stock("A", MADRID, 5);
        var group = reserve("o", "A", 2);
        passDeadline(group);
        expireReservations.expireBatch();
        var same = new PaymentCommand(event(), "o", null, "pay-1");
        List<Callable<Object>> tasks = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            var command = i % 2 == 0 ? same : new PaymentCommand(event(), "o", group.id(), "pay-1");
            tasks.add(() -> confirmReservation.confirm(command));
        }
        simultaneously(tasks);
        assertThat(reserved("A", MADRID)).isEqualTo(2);
        assertThat(events("OrderReadyForPicking")).isEqualTo(1);
    }

    @RepeatedTest(5)
    void cancellationRacingPaymentNeverLeaksStock() throws Exception {
        stock("A", MADRID, 5);
        var group = reserve("o", "A", 2);
        simultaneously(List.<Callable<Object>>of(
                () -> confirmReservation.confirm(new PaymentCommand(event(), "o", null, null)),
                () -> cancelReservation.cancel(new CancelReservationUseCase.Command(group.id(), "c", "corr"))));
        assertThat(statusOf(group)).isEqualTo("CANCELLED");
        assertThat(reserved("A", MADRID)).isZero();
        assertThat(events("StockReleased")).isEqualTo(1);
    }

    @Test
    void severalExpiryWorkersReleaseEachReservationOnce() throws Exception {
        stock("A", MADRID, 30);
        for (int i = 0; i < 30; i++) {
            passDeadline(reserve("o" + i, "A", 1));
        }
        var results = simultaneously(Collections.<Callable<ExpireReservationsUseCase.BatchResult>>nCopies(5, () -> expireReservations.expireBatch()));
        assertThat(results).allSatisfy(r -> assertThat(r.failures()).isEmpty());
        assertThat(results.stream().mapToInt(ExpireReservationsUseCase.BatchResult::expired).sum()).isEqualTo(30);
        assertThat(reserved("A", MADRID)).isZero();
        assertThat(events("StockReleased")).isEqualTo(30);
    }

    @Test
    void simultaneousShortPicksCompensateAndReassignOnce() throws Exception {
        stock("A", MADRID, 5);
        stock("A", CENTRAL, 5);
        reserve("o", "A", 1);
        confirmReservation.confirm(new PaymentCommand(event(), "o", null, null));
        var sameEvent = new ShortPickCommand(event(), "o", new Sku("A"), new Quantity(1), new CenterId(MADRID));
        var otherEvent = new ShortPickCommand(event(), "o", new Sku("A"), new Quantity(1), new CenterId(MADRID));
        List<Callable<Object>> tasks = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            var command = i % 2 == 0 ? sameEvent : otherEvent;
            tasks.add(() -> {
                handleShortPick.handle(command);
                return true;
            });
        }
        simultaneously(tasks);
        assertThat(reserved("A", MADRID)).isZero();
        assertThat(reserved("A", CENTRAL)).isEqualTo(1);
        assertThat(events("OrderReassigned")).isEqualTo(1);
    }

    @Test
    void stockCorrectionsRacingReservationsNeverOversell() throws Exception {
        stock("A", MADRID, 20);
        List<Callable<Boolean>> tasks = new ArrayList<>(buyers(40, "A"));
        tasks.add(() -> {
            updateInventory.adjust(new UpdateInventoryUseCase.Adjust(event(), new Sku("A"), new CenterId(MADRID), 10,
                    false, 1));
            return false;
        });
        long sold = simultaneously(tasks).stream().filter(won -> won).count();
        assertThat(sold).isBetween(20L, 30L);
        assertThat(count("SELECT physical_qty - reserved_qty FROM inventory_stock")).isEqualTo(30 - sold);
    }
}
