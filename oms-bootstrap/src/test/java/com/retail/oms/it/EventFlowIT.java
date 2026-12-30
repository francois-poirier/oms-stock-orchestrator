package com.retail.oms.it;

import com.retail.oms.application.port.in.HandleShortPickUseCase;
import com.retail.oms.application.port.out.OutboxPort;
import com.retail.oms.domain.event.DomainEvent.StockReserved;
import com.retail.oms.domain.model.ReservationGroup;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.IllegalTransactionStateException;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Kafka consumers end to end, including redelivery, retry topics and dead letters. */
class EventFlowIT extends IntegrationTest {
    private static final Duration PATIENCE = Duration.ofSeconds(30);

    @Autowired
    private KafkaTemplate<Object, Object> kafka;
    @Autowired
    private KafkaContainer broker;
    @Autowired
    private OutboxPort outbox;
    @Autowired
    private HandleShortPickUseCase handleShortPick;

    private static String event(UUID id, String type, String payload) {
        return "{\"eventId\":\"%s\",\"eventType\":\"%s\",\"eventVersion\":1,\"payload\":%s}".formatted(id, type, payload);
    }

    private void send(String topic, String key, String message) {
        kafka.send(topic, key, message).join();
    }

    private void pay(String order) {
        send("payments.events", order, event(UUID.randomUUID(), "PaymentConfirmed", "{\"orderId\":\"" + order + "\"}"));
    }

    private void awaitStatus(ReservationGroup group, String status) {
        await().atMost(PATIENCE).untilAsserted(() -> assertThat(statusOf(group)).isEqualTo(status));
    }

    private void awaitProcessed(UUID eventId) {
        await().atMost(PATIENCE).until(() -> jdbc.sql("SELECT count(*) FROM processed_events WHERE event_id = ?")
                .param(eventId).query(Long.class).single() == 1);
    }

    private static String shortPick(UUID id, String order) {
        return event(id, "ShortPickReported", """
                {"orderId":"%s","sku":"A","quantity":1,"centerId":"MADRID-01"}""".formatted(order));
    }

    @Test
    void aRedeliveredPaymentConfirmsOnce() {
        stock("A", MADRID, 5);
        var group = reserve("pay-1", "A", 1);
        String message = event(UUID.randomUUID(), "PaymentConfirmed", "{\"orderId\":\"pay-1\"}");
        for (int i = 0; i < 3; i++) {
            send("payments.events", "pay-1", message);
        }
        awaitStatus(group, "HARD");
        // The same key guarantees order: once this marker is processed, so are the duplicates before it.
        var marker = UUID.randomUUID();
        send("payments.events", "pay-1", event(marker, "PaymentConfirmed", "{\"orderId\":\"pay-1\"}"));
        awaitProcessed(marker);
        assertThat(events("OrderReadyForPicking")).isEqualTo(1);
        assertThat(count("SELECT count(*) FROM stock_reservations WHERE expires_at IS NOT NULL")).isZero();
    }

    @Test
    void aRejectedPaymentReleasesTheStock() {
        stock("A", MADRID, 5);
        var group = reserve("pay-2", "A", 1);
        send("payments.events", "pay-2", event(UUID.randomUUID(), "PaymentRejected", "{\"orderId\":\"pay-2\"}"));
        awaitStatus(group, "CANCELLED");
        assertThat(reserved("A", MADRID)).isZero();
    }

    @Test
    void aShortPickSurvivesTransientSourcingFailuresThroughRetryTopics() {
        stock("A", MADRID, 5);
        stock("A", CENTRAL, 5);
        var group = reserve("sp-1", "A", 1);
        pay("sp-1");
        awaitStatus(group, "HARD");
        ((FaultySourcing) sourcing).failuresLeft.set(2);

        send("fulfillment.events", "sp-1", shortPick(UUID.randomUUID(), "sp-1"));

        await().atMost(PATIENCE).untilAsserted(() -> assertThat(events("OrderReassigned")).isEqualTo(1));
        assertThat(count("SELECT attempts FROM fulfillment_sagas")).isEqualTo(3);
        assertThat(reserved("A", CENTRAL)).isEqualTo(1);
        assertThat(count("SELECT quarantined_qty FROM inventory_stock WHERE center_id = 'MADRID-01'")).isEqualTo(1);
        assertThat(events("CycleCountRequested")).isEqualTo(1);
    }

    @Test
    void aSagaWhoseRetriesRanOutIsFinishedByTheRecoveryJob() {
        stock("A", MADRID, 5);
        stock("A", CENTRAL, 5);
        var group = reserve("sp-2", "A", 1);
        pay("sp-2");
        awaitStatus(group, "HARD");
        ((FaultySourcing) sourcing).failuresLeft.set(7);
        var eventId = UUID.randomUUID();
        send("fulfillment.events", "sp-2", shortPick(eventId, "sp-2"));
        assertThat(deadLetter("fulfillment.events-dlt", eventId.toString())).isNotNull();

        jdbc.sql("UPDATE fulfillment_sagas SET updated_at = now() - interval '1 hour'").update();
        assertThat(handleShortPick.resumePending()).isEqualTo(1);
        assertThat(events("OrderReassigned")).isEqualTo(1);
    }

    private void sendStock(long physical, long version) {
        var id = UUID.randomUUID();
        send("inventory.source.events", "A:MADRID-01", event(id, "PhysicalStockUpdated", """
                {"sku":"A","centerId":"MADRID-01","physicalQuantity":%d,"sourceVersion":%d}""".formatted(physical, version)));
        awaitProcessed(id);
    }

    private void ship(String order, long version) {
        var id = UUID.randomUUID();
        send("fulfillment.events", order, event(id, "ShipmentConfirmed", """
                {"orderId":"%s","sku":"A","quantity":2,"centerId":"MADRID-01","sourceVersion":%d}"""
                .formatted(order, version)));
        awaitProcessed(id);
    }

    /** The goods issue is ledger version 2: stock goes from 10 to 8 whichever event arrives first. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aShipmentAndItsStockUpdateDeductOnceInAnyOrder(boolean shipmentFirst) {
        String order = "ship-" + shipmentFirst;
        sendStock(10, 1);
        var group = reserve(order, "A", 2);
        pay(order);
        awaitStatus(group, "HARD");
        if (shipmentFirst) {
            ship(order, 2);
            assertThat(count("SELECT physical_qty FROM inventory_stock")).isEqualTo(8);
            sendStock(10, 1); // an outdated snapshot must not bring the shipped units back
            sendStock(8, 2);
        } else {
            sendStock(8, 2);
            ship(order, 2);
        }
        assertThat(statusOf(group)).isEqualTo("FULFILLED");
        assertThat(count("SELECT physical_qty FROM inventory_stock")).isEqualTo(8);
        assertThat(reserved("A", MADRID)).isZero();
    }

    @Test
    void inventoryEventsApplyInSourceOrderAndQuarantineIsReleasedExplicitly() {
        String key = "INV:MADRID-01";
        send("inventory.source.events", key, event(UUID.randomUUID(), "PhysicalStockUpdated", """
                {"sku":"INV","centerId":"MADRID-01","physicalQuantity":10,"safetyStock":2,"sourceVersion":5}"""));
        send("inventory.source.events", key, event(UUID.randomUUID(), "PhysicalStockUpdated", """
                {"sku":"INV","centerId":"MADRID-01","physicalQuantity":99,"sourceVersion":4}"""));
        await().atMost(PATIENCE).until(() -> count("SELECT count(*) FROM processed_events") == 2);
        assertThat(count("SELECT physical_qty FROM inventory_stock")).isEqualTo(10);

        jdbc.sql("UPDATE inventory_stock SET quarantine = TRUE, quarantined_qty = 1").update();
        var release = UUID.randomUUID();
        send("inventory.source.events", key, event(release, "InventoryAdjusted", """
                {"sku":"INV","centerId":"MADRID-01","delta":-3,"releaseQuarantine":true,"sourceVersion":6}"""));
        awaitProcessed(release);
        assertThat(count("""
                SELECT physical_qty - quarantined_qty - safety_stock FROM inventory_stock WHERE NOT quarantine"""))
                .isEqualTo(5);
        assertThat(events("AtpChanged")).isEqualTo(2);
    }

    @Test
    void malformedEventsGoStraightToTheDeadLetterTopic() {
        String broken = "broken-" + UUID.randomUUID();
        send("payments.events", "x", broken);
        assertThat(deadLetter("payments.events-dlt", broken)).isNotNull();
        assertThat(records("payments.events-retry-0", Duration.ofSeconds(1))).noneMatch(r -> r.value().contains(broken));
    }

    /** Production topics are provisioned in advance, so their names must not depend on the delays. */
    @Test
    void everyRetryAttemptHasItsOwnTopic() {
        Map<String, Object> config = Map.of("bootstrap.servers", broker.getBootstrapServers());
        try (var consumer = new DefaultKafkaConsumerFactory<>(config, new StringDeserializer(), new StringDeserializer())
                .createConsumer()) {
            assertThat(consumer.listTopics().keySet().stream().filter(t -> t.startsWith("payments.events-")))
                    .containsExactlyInAnyOrder("payments.events-retry-0", "payments.events-retry-1",
                            "payments.events-retry-2", "payments.events-retry-3", "payments.events-retry-4",
                            "payments.events-retry-5", "payments.events-dlt");
        }
    }

    @Test
    void theOutboxStoresACompleteEnvelopeAndRefusesToWriteOutsideATransaction() {
        stock("A", MADRID, 5);
        var group = reserve("env-1", "A", 1);
        var envelope = jdbc.sql("""
                        SELECT payload->>'eventType' AS type, payload->>'aggregateId' AS aggregate,
                               payload->>'correlationId' AS correlation, payload->'payload'->>'reservationId' AS reservation,
                               payload->>'eventId' = event_id::text AS same_id
                        FROM outbox_events WHERE event_type = 'StockReserved'""").query().singleRow();
        assertThat(envelope).containsEntry("type", "StockReserved").containsEntry("correlation", "corr")
                .containsEntry("aggregate", group.lines().getFirst().id().toString())
                .containsEntry("reservation", group.id().toString()).containsEntry("same_id", true);
        assertThatThrownBy(() -> outbox.append(new StockReserved(group.lines().getFirst()),
                new OutboxPort.Trace("corr", null))).isInstanceOf(IllegalTransactionStateException.class);
    }

    private ConsumerRecord<String, String> deadLetter(String topic, String text) {
        List<ConsumerRecord<String, String>> found = new ArrayList<>();
        await().atMost(PATIENCE).until(() -> {
            records(topic, Duration.ofSeconds(1)).stream().filter(r -> r.value().contains(text)).forEach(found::add);
            return !found.isEmpty();
        });
        return found.getFirst();
    }

    private List<ConsumerRecord<String, String>> records(String topic, Duration time) {
        Map<String, Object> config = Map.of("bootstrap.servers", broker.getBootstrapServers(),
                "group.id", UUID.randomUUID().toString(), "auto.offset.reset", "earliest");
        List<ConsumerRecord<String, String>> result = new ArrayList<>();
        try (var consumer = new DefaultKafkaConsumerFactory<>(config, new StringDeserializer(), new StringDeserializer())
                .createConsumer()) {
            var partitions = consumer.partitionsFor(topic).stream()
                    .map(p -> new org.apache.kafka.common.TopicPartition(p.topic(), p.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            long end = System.nanoTime() + time.toNanos();
            while (System.nanoTime() < end) {
                consumer.poll(Duration.ofMillis(200)).forEach(result::add);
            }
        }
        return result;
    }
}
