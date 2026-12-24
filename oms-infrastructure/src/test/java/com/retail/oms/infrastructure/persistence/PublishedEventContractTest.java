package com.retail.oms.infrastructure.persistence;

import com.retail.oms.domain.event.DomainEvent;
import com.retail.oms.domain.event.DomainEvent.*;
import com.retail.oms.domain.model.*;
import com.retail.oms.infrastructure.contract.EventSchemas;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** Every event the OMS publishes must match its schema in {@code contracts/events}. */
class PublishedEventContractTest {
    private static final Instant NOW = Instant.parse("2026-12-23T12:00:00Z");
    private static final CenterId CENTRAL = new CenterId("CENTRAL");
    private static final Reservation SOFT = Reservation.soft(ReservationGroupId.random(), null, "cart-1",
            new Sku("A"), new CenterId("MADRID"), new Quantity(2), new Destination("ES", "28001"), NOW, Duration.ofMinutes(15));
    private static final Reservation HARD = SOFT.confirm("order-1", NOW);
    private static final Reservation FAILED = HARD.shortPick(NOW);

    static Stream<DomainEvent> events() {
        return Stream.of(new StockReserved(SOFT), new ReservationConfirmed(HARD), new ReservationFulfilled(HARD.fulfill(NOW)),
                new StockReleased(HARD.cancel(NOW), ReleaseReason.CANCELLED),
                new OrderReadyForPicking("order-1", HARD.groupId(), HARD.centerId(),
                        List.of(new OrderReadyForPicking.Item(HARD.id(), HARD.sku(), HARD.quantity()))),
                new OrderReassigned("order-1", HARD.centerId(), FAILED.replacementAt(CENTRAL, NOW), FAILED.id()),
                new FulfillmentException("order-1", HARD.sku(), HARD.quantity(), null, FulfillmentException.Reason.LATE_PAYMENT),
                new CycleCountRequested(HARD.sku(), HARD.centerId(), new Quantity(1), true, "order-1"),
                new AtpChanged(new StockPosition(HARD.sku(), HARD.centerId(), 5, 0, 0, 0, false, 3, NOW)));
    }

    @ParameterizedTest
    @MethodSource("events")
    void payloadMatchesItsSchema(DomainEvent event) {
        String payload = new JsonMapper().writeValueAsString(JdbcOutboxAdapter.payload(event));
        assertThat(EventSchemas.violations(event.type(), payload)).isEmpty();
    }

    @Test
    void everyEventTypeIsCovered() {
        assertThat(events().map(Object::getClass)).containsAll(leaves(DomainEvent.class).toList());
    }

    private static Stream<Class<?>> leaves(Class<?> type) {
        return type.isSealed() ? Stream.of(type.getPermittedSubclasses()).flatMap(PublishedEventContractTest::leaves)
                : Stream.of(type);
    }

    @ParameterizedTest
    @EnumSource(FulfillmentException.Reason.class)
    void everyExceptionReasonIsDocumented(FulfillmentException.Reason reason) {
        assertThat(documented("FulfillmentException")).contains(reason.name());
    }

    @ParameterizedTest
    @EnumSource(ReleaseReason.class)
    void everyReleaseReasonIsDocumented(ReleaseReason reason) {
        assertThat(documented("StockReleased")).contains(reason.name());
    }

    private static List<String> documented(String event) {
        return EventSchemas.read(event).at("/properties/reason/enum").valueStream().map(JsonNode::stringValue).toList();
    }
}
