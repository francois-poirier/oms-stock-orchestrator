package com.retail.oms.infrastructure.messaging;

import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/** Makes dead letters visible. The record itself stays on the dead-letter topic for inspection and replay. */
@Component
class DeadLetterRecorder {
    private static final Logger log = LoggerFactory.getLogger(DeadLetterRecorder.class);

    private final MeterRegistry metrics;

    DeadLetterRecorder(MeterRegistry metrics) {
        this.metrics = metrics;
    }

    void record(ConsumerRecord<String, String> record) {
        metrics.counter("oms.events.dead_letters", "topic", record.topic()).increment();
        Header cause = record.headers().lastHeader(KafkaHeaders.EXCEPTION_CAUSE_FQCN);
        log.error("Dead letter on {} partition {} offset {} caused by {}", record.topic(), record.partition(),
                record.offset(), cause == null ? "unknown" : new String(cause.value(), StandardCharsets.UTF_8));
    }
}
