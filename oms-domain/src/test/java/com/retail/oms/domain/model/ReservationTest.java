package com.retail.oms.domain.model;

import com.retail.oms.domain.exception.IllegalReservationTransitionException;
import com.retail.oms.domain.exception.InvalidValueException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Set;

import static com.retail.oms.domain.model.ReservationStatus.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ReservationTest {
    private static final Instant NOW = Instant.parse("2026-12-23T12:00:00Z");
    private static final Duration TTL = Duration.ofMinutes(15);

    private static Reservation soft() {
        return Reservation.soft(ReservationGroupId.random(), "order-1", "cart-1", new Sku("SKU-1"),
                new CenterId("MADRID-01"), new Quantity(2), new Destination("ES", "28001"), NOW, TTL);
    }

    @ParameterizedTest
    @EnumSource(ReservationStatus.class)
    void allowsExactlyTheSpecifiedTransitions(ReservationStatus from) {
        Map<ReservationStatus, Set<ReservationStatus>> allowed = Map.of(
                SOFT, Set.of(HARD, EXPIRED, CANCELLED),
                HARD, Set.of(CANCELLED, CANCELLED_SHORT_PICK, FULFILLED, ALLOCATION_TIMED_OUT),
                EXPIRED, Set.of(), CANCELLED, Set.of(), CANCELLED_SHORT_PICK, Set.of(),
                FULFILLED, Set.of(), ALLOCATION_TIMED_OUT, Set.of());
        for (ReservationStatus to : ReservationStatus.values()) {
            assertThat(from.canTransitionTo(to)).as("%s -> %s", from, to).isEqualTo(allowed.get(from).contains(to));
        }
    }

    @Test
    void softReservationExpiresAfterItsTtl() {
        Reservation r = soft();
        assertThat(r.expiresAt()).isEqualTo(NOW.plus(TTL));
        assertThatThrownBy(() -> r.expire(NOW.plus(TTL))).isInstanceOf(IllegalReservationTransitionException.class);
        assertThat(r.expire(NOW.plus(TTL).plusMillis(1)).status()).isEqualTo(EXPIRED);
    }

    @Test
    void confirmingClearsTheExpirationAndRecordsTheOrder() {
        Reservation hard = soft().confirm("order-9", NOW);
        assertThat(hard.status()).isEqualTo(HARD);
        assertThat(hard.expiresAt()).isNull();
        assertThat(hard.orderId()).isEqualTo("order-9");
    }

    @Test
    void hardReservationNeverExpires() {
        Reservation hard = soft().confirm("order-1", NOW);
        assertThatThrownBy(() -> hard.expire(NOW.plus(Duration.ofDays(30))))
                .isInstanceOf(IllegalReservationTransitionException.class);
    }

    @Test
    void replacementIsANewHardReservationTracedToTheFailedOne() {
        Reservation failed = soft().confirm("order-1", NOW).shortPick(NOW);
        Reservation replacement = failed.replacementAt(new CenterId("CENTRAL"), NOW);
        assertThat(replacement.id()).isNotEqualTo(failed.id());
        assertThat(replacement.status()).isEqualTo(HARD);
        assertThat(replacement.originalReservationId()).isEqualTo(failed.id());
        assertThat(replacement.quantity()).isEqualTo(failed.quantity());
        assertThatThrownBy(() -> failed.replacementAt(failed.centerId(), NOW))
                .isInstanceOf(IllegalReservationTransitionException.class);
    }

    @ParameterizedTest
    @ValueSource(longs = {0, -1, Long.MIN_VALUE})
    void rejectsNonPositiveQuantities(long value) {
        assertThatThrownBy(() -> new Quantity(value)).isInstanceOf(InvalidValueException.class);
    }

    @ParameterizedTest
    @CsvSource({
            // physical, reserved, quarantined, safety, flag, expected ATP
            "10, 3, 2, 1, false, 4",
            "10, 0, 0, 0, true, 0",
            "5, 5, 0, 0, false, 0",
            "2, 0, 0, 3, false, 0",
            "-4, 0, 0, 0, false, 0"})
    void computesAvailableToPromise(long physical, long reserved, long quarantined, long safety, boolean flag, long atp) {
        var position = new StockPosition(new Sku("SKU-1"), new CenterId("C"), physical, reserved, quarantined, safety,
                flag, 1, NOW);
        assertThat(position.availableToPromise()).isEqualTo(atp);
    }

    @Test
    void sagaStaysPendingUntilAttemptsRunOut() {
        Reservation failed = soft().confirm("order-1", NOW).shortPick(NOW);
        var saga = FulfillmentSaga.start(java.util.UUID.randomUUID(), failed, "order-1", "corr", NOW);
        var once = saga.attemptFailed("timeout", 2, NOW);
        assertThat(once.isPending()).isTrue();
        var twice = once.attemptFailed("timeout", 2, NOW);
        assertThat(twice.state()).isEqualTo(FulfillmentSaga.State.FAILED);
        assertThatThrownBy(() -> twice.reassigned(new CenterId("CENTRAL"), NOW)).isInstanceOf(InvalidValueException.class);
    }
}
