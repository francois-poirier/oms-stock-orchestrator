package com.retail.oms.infrastructure.persistence;

import com.retail.oms.application.port.out.OutboxPort;
import com.retail.oms.domain.event.DomainEvent;
import com.retail.oms.domain.event.DomainEvent.AtpChanged;
import com.retail.oms.domain.event.DomainEvent.CycleCountRequested;
import com.retail.oms.domain.event.DomainEvent.FulfillmentException;
import com.retail.oms.domain.event.DomainEvent.OrderReadyForPicking;
import com.retail.oms.domain.event.DomainEvent.OrderReassigned;
import com.retail.oms.domain.event.DomainEvent.ReservationConfirmed;
import com.retail.oms.domain.event.DomainEvent.ReservationFulfilled;
import com.retail.oms.domain.event.DomainEvent.StockReleased;
import com.retail.oms.domain.event.DomainEvent.StockReserved;
import com.retail.oms.domain.model.Reservation;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

/** Writes complete event envelopes; Debezium publishes them. */
@Repository
class JdbcOutboxAdapter implements OutboxPort {
    static final int EVENT_VERSION = 1;

    private final JdbcClient jdbc;
    private final JsonMapper json;
    private final String producer;

    JdbcOutboxAdapter(JdbcClient jdbc, JsonMapper json, @Value("${spring.application.name}") String producer) {
        this.jdbc = jdbc;
        this.json = json;
        this.producer = producer;
    }

    /** MANDATORY: an event written outside the business transaction would defeat the outbox. */
    @Override
    @Transactional(propagation = Propagation.MANDATORY)
    public void append(DomainEvent event, Trace trace) {
        UUID eventId = UUID.randomUUID();
        Instant occurredAt = Instant.now();
        String aggregateType = event.aggregate().name().toLowerCase(Locale.ROOT);
        Map<String, @Nullable Object> envelope = new LinkedHashMap<>();
        envelope.put("eventId", eventId);
        envelope.put("eventType", event.type());
        envelope.put("eventVersion", EVENT_VERSION);
        envelope.put("occurredAt", occurredAt.toString());
        envelope.put("producer", producer);
        envelope.put("correlationId", trace.correlationId());
        envelope.put("causationId", trace.causationId());
        envelope.put("aggregateType", aggregateType);
        envelope.put("aggregateId", event.aggregateId());
        envelope.put("payload", payload(event));
        jdbc.sql("""
                        INSERT INTO outbox_events (event_id, aggregate_type, aggregate_id, event_type, event_version,
                            payload, headers, occurred_at)
                        VALUES (:id, :aggregateType, :aggregateId, :type, :version, CAST(:payload AS JSONB),
                            CAST(:headers AS JSONB), :occurredAt)
                        """)
                .param("id", eventId).param("aggregateType", aggregateType).param("aggregateId", event.aggregateId())
                .param("type", event.type()).param("version", EVENT_VERSION)
                .param("payload", json.writeValueAsString(envelope))
                .param("headers", json.writeValueAsString(Map.of("correlationId", trace.correlationId())))
                .param("occurredAt", Columns.utc(occurredAt))
                .update();
    }

    static Map<String, @Nullable Object> payload(DomainEvent event) {
        Map<String, @Nullable Object> p = new LinkedHashMap<>();
        switch (event) {
            case StockReserved e -> {
                putReservation(p, e.reservation());
                p.put("expiresAt", String.valueOf(e.reservation().expiresAt()));
            }
            case ReservationConfirmed e -> putReservation(p, e.reservation());
            case ReservationFulfilled e -> putReservation(p, e.reservation());
            case StockReleased e -> {
                putReservation(p, e.reservation());
                p.put("reason", e.reason().name());
            }
            case OrderReadyForPicking e -> {
                p.put("orderId", e.orderId());
                p.put("reservationId", e.groupId().toString());
                p.put("centerId", e.centerId().value());
                p.put("items", e.items().stream().map(i -> Map.of("lineId", i.reservationId().toString(),
                        "sku", i.sku().value(), "quantity", i.quantity().value())).toList());
            }
            case OrderReassigned e -> {
                p.put("orderId", e.orderId());
                p.put("originalCenterId", e.originalCenterId().value());
                p.put("newCenterId", e.replacement().centerId().value());
                p.put("failedLineId", e.failedReservationId().toString());
                p.put("newLineId", e.replacement().id().toString());
                p.put("reservationId", e.replacement().groupId().toString());
                p.put("sku", e.replacement().sku().value());
                p.put("quantity", e.replacement().quantity().value());
            }
            case FulfillmentException e -> {
                var center = e.failedCenterId();
                p.put("orderId", e.orderId());
                p.put("sku", e.sku().value());
                p.put("quantity", e.quantity().value());
                p.put("failedCenterId", center == null ? null : center.value());
                p.put("reason", e.reason().name());
            }
            case CycleCountRequested e -> {
                p.put("sku", e.sku().value());
                p.put("centerId", e.centerId().value());
                p.put("missingQuantity", e.missing().value());
                p.put("blocked", e.blocked());
                p.put("orderId", e.orderId());
            }
            case AtpChanged e -> {
                p.put("sku", e.position().sku().value());
                p.put("centerId", e.position().centerId().value());
                p.put("atp", e.position().availableToPromise());
                p.put("version", e.position().version());
                p.put("updatedAt", e.position().updatedAt().toString());
            }
        }
        return p;
    }

    /** {@code reservationId} is the id known to API clients; {@code lineId} identifies this SKU line. */
    private static void putReservation(Map<String, @Nullable Object> p, Reservation r) {
        p.put("reservationId", r.groupId().toString());
        p.put("lineId", r.id().toString());
        p.put("orderId", r.orderId());
        p.put("cartId", r.cartId());
        p.put("sku", r.sku().value());
        p.put("quantity", r.quantity().value());
        p.put("centerId", r.centerId().value());
    }
}
