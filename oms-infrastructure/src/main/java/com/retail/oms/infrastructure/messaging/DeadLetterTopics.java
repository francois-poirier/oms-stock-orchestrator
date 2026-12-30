package com.retail.oms.infrastructure.messaging;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.function.Function;

/**
 * Reads dead-letter topics by position. Partitions are assigned by hand and nothing is committed, so reading never
 * moves a consumer group or removes a record.
 */
@Component
class DeadLetterTopics {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private final ConsumerFactory<String, String> consumers;

    DeadLetterTopics(ConsumerFactory<String, String> consumers) {
        this.consumers = consumers;
    }

    /** The offsets still retained: from {@code earliest} inclusive to {@code end} exclusive. */
    record Range(int partition, long earliest, long end) {
    }

    List<Range> ranges(String topic) {
        return withConsumer(consumer -> {
            List<PartitionInfo> partitions = consumer.listTopics(TIMEOUT).getOrDefault(topic, List.of());
            var assigned = partitions.stream().map(p -> new TopicPartition(topic, p.partition())).toList();
            var earliest = consumer.beginningOffsets(assigned, TIMEOUT);
            var end = consumer.endOffsets(assigned, TIMEOUT);
            return assigned.stream().sorted((a, b) -> Integer.compare(a.partition(), b.partition()))
                    .map(p -> new Range(p.partition(), Objects.requireNonNull(earliest.get(p)),
                            Objects.requireNonNull(end.get(p)))).toList();
        });
    }

    /** Up to {@code count} records in offset order, starting at {@code offset}, which must be within the range. */
    List<ConsumerRecord<String, String>> read(String topic, Range range, long offset, int count) {
        if (offset < range.earliest() || offset >= range.end()) {
            return List.of();
        }
        return withConsumer(consumer -> {
            var partition = new TopicPartition(topic, range.partition());
            consumer.assign(List.of(partition));
            consumer.seek(partition, offset);
            var records = new ArrayList<ConsumerRecord<String, String>>();
            long deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (records.size() < count && consumer.position(partition) < range.end()
                    && System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(200)).records(partition)) {
                    if (records.size() < count && record.offset() < range.end()) {
                        records.add(record);
                    }
                }
            }
            return records;
        });
    }

    private <T> T withConsumer(Function<Consumer<String, String>, T> work) {
        var overrides = new Properties();
        overrides.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        // Asking about a topic that does not exist yet must not create it.
        overrides.setProperty(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
        try (var consumer = consumers.createConsumer("oms-dead-letter-reader", null, null, overrides)) {
            return work.apply(consumer);
        }
    }
}
