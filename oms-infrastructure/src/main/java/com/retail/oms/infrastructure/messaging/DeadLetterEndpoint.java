package com.retail.oms.infrastructure.messaging;

import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.actuate.endpoint.InvalidEndpointRequestException;
import org.springframework.boot.actuate.endpoint.SecurityContext;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.actuate.endpoint.annotation.Selector;
import org.springframework.boot.actuate.endpoint.annotation.WriteOperation;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * Lets operators inspect and replay dead letters (FR-EVT-006).
 *
 * <p>A replay hands the stored message to the listener of its source topic inside this service. Nothing is published
 * to Kafka, so other consumers of a shared topic do not receive the event again. Deduplication and version checks
 * apply as they do to a redelivery, and the record stays on the dead-letter topic.
 */
@Component
@Endpoint(id = "deadletters")
class DeadLetterEndpoint {
    private static final Logger log = LoggerFactory.getLogger(DeadLetterEndpoint.class);
    private static final String SUFFIX = "-dlt";
    private static final int DEFAULT_LIMIT = 20;
    private static final int MAX_BATCH = 100;

    private final DeadLetterTopics topics;
    private final Map<String, Consumer<String>> listeners = new LinkedHashMap<>();
    private final JsonMapper json;
    private final MeterRegistry metrics;
    private final Duration deduplicationRetention;

    DeadLetterEndpoint(DeadLetterTopics topics, JsonMapper json, MeterRegistry metrics,
                       PaymentEventsListener payments, FulfillmentEventsListener fulfillment,
                       InventoryEventsListener inventory, AtpProjectionListener projection,
                       @Value("${oms.kafka.topics.payments}") String paymentsTopic,
                       @Value("${oms.kafka.topics.fulfillment}") String fulfillmentTopic,
                       @Value("${oms.kafka.topics.inventory-source}") String inventoryTopic,
                       @Value("${oms.kafka.topics.stock}") String stockTopic,
                       @Value("${oms.retention.processed-events}") Duration deduplicationRetention) {
        this.deduplicationRetention = deduplicationRetention;
        this.topics = topics;
        this.json = json;
        this.metrics = metrics;
        listeners.put(paymentsTopic, payments::on);
        listeners.put(fulfillmentTopic, fulfillment::on);
        listeners.put(inventoryTopic, inventory::on);
        listeners.put(stockTopic, projection::on);
    }

    record TopicSummary(String topic, long retained) {
    }

    record DeadLetter(int partition, long offset, Instant timestamp, @Nullable String key, @Nullable String eventId,
                      @Nullable String eventType, @Nullable String cause, @Nullable String error, String message) {
    }

    record DeadLetters(String topic, List<DeadLetterTopics.Range> partitions, List<DeadLetter> records) {
    }

    enum Status { PROCESSED, FAILED }

    record Outcome(long offset, @Nullable String eventId, Status status, @Nullable String error) {
    }

    record ReplayResult(String topic, int partition, List<Outcome> outcomes) {
    }

    @ReadOperation
    List<TopicSummary> summary() {
        return listeners.keySet().stream()
                .map(topic -> new TopicSummary(topic, topics.ranges(topic + SUFFIX).stream()
                        .mapToLong(r -> r.end() - r.earliest()).sum()))
                .toList();
    }

    /** Per partition, the {@code limit} most recent dead letters, or the ones starting at {@code fromOffset}. */
    @ReadOperation
    DeadLetters list(@Selector String topic, @Nullable Integer limit, @Nullable Long fromOffset) {
        listenerOf(topic);
        int size = bounded(limit == null ? DEFAULT_LIMIT : limit, "limit");
        var ranges = topics.ranges(topic + SUFFIX);
        var records = new ArrayList<DeadLetter>();
        for (var range : ranges) {
            long start = Math.max(range.earliest(), fromOffset == null ? range.end() - size : fromOffset);
            topics.read(topic + SUFFIX, range, start, size).forEach(r -> records.add(describe(r)));
        }
        return new DeadLetters(topic, ranges, records);
    }

    /**
     * Replays {@code count} dead letters of one partition in offset order. It stops at the first failure, so that
     * later events of the same key do not overtake the failed one.
     */
    @WriteOperation
    ReplayResult replay(SecurityContext security, @Selector String topic, int partition, long offset,
                        @Nullable Integer count) {
        Consumer<String> listener = listenerOf(topic);
        int size = bounded(count == null ? 1 : count, "count");
        var range = topics.ranges(topic + SUFFIX).stream().filter(r -> r.partition() == partition).findFirst()
                .orElseThrow(() -> new InvalidEndpointRequestException("unknown partition", "Unknown partition"));
        var records = topics.read(topic + SUFFIX, range, offset, size);
        if (records.isEmpty()) {
            throw new InvalidEndpointRequestException("no dead letter at this offset", "No dead letter at this offset");
        }
        var principal = security.getPrincipal();
        String operator = principal == null ? "anonymous" : principal.getName();
        var outcomes = new ArrayList<Outcome>();
        for (var record : records) {
            Outcome outcome = replay(listener, record);
            outcomes.add(outcome);
            metrics.counter("oms.events.dead_letter_replays", "topic", topic,
                    "outcome", outcome.status().name().toLowerCase(java.util.Locale.ROOT)).increment();
            log.info("Dead letter replayed by {}: {} partition {} offset {} event {} status {}", operator,
                    record.topic(), record.partition(), record.offset(), outcome.eventId(), outcome.status());
            if (outcome.status() == Status.FAILED) {
                break;
            }
        }
        return new ReplayResult(topic, partition, outcomes);
    }

    private Outcome replay(Consumer<String> listener, ConsumerRecord<String, String> record) {
        String eventId = field(record.value(), "eventId");
        // An earlier successful replay may no longer be remembered, so the event could take effect twice.
        if (Instant.ofEpochMilli(record.timestamp()).isBefore(Instant.now().minus(deduplicationRetention))) {
            return new Outcome(record.offset(), eventId, Status.FAILED,
                    "older than the retention of processed events, so it cannot be replayed safely");
        }
        try {
            listener.accept(record.value());
            return new Outcome(record.offset(), eventId, Status.PROCESSED, null);
        } catch (RuntimeException e) {
            log.warn("Replay of {} partition {} offset {} failed", record.topic(), record.partition(),
                    record.offset(), e);
            return new Outcome(record.offset(), eventId, Status.FAILED,
                    e.getClass().getSimpleName() + ": " + e.getMessage());
        }
    }

    private Consumer<String> listenerOf(String topic) {
        Consumer<String> listener = listeners.get(topic);
        if (listener == null) {
            String reason = "topic must be one of " + listeners.keySet();
            throw new InvalidEndpointRequestException(reason, reason);
        }
        return listener;
    }

    private static int bounded(int value, String name) {
        if (value < 1 || value > MAX_BATCH) {
            String reason = name + " must be between 1 and " + MAX_BATCH;
            throw new InvalidEndpointRequestException(reason, reason);
        }
        return value;
    }

    private DeadLetter describe(ConsumerRecord<String, String> record) {
        return new DeadLetter(record.partition(), record.offset(), Instant.ofEpochMilli(record.timestamp()),
                record.key(), field(record.value(), "eventId"), field(record.value(), "eventType"),
                header(record, KafkaHeaders.EXCEPTION_CAUSE_FQCN), header(record, KafkaHeaders.EXCEPTION_MESSAGE),
                record.value());
    }

    /** Dead letters include malformed messages, so the envelope is read leniently. */
    private @Nullable String field(String message, String name) {
        try {
            var node = json.readTree(message).get(name);
            return node != null && node.isString() ? node.stringValue() : null;
        } catch (JacksonException e) {
            return null;
        }
    }

    private static @Nullable String header(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
