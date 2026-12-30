package com.retail.oms.bootstrap;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;

/**
 * @param processedEvents must be longer than Kafka can redeliver an event, or a redelivery takes effect twice
 */
@ConfigurationProperties("oms.retention")
record RetentionProperties(@DefaultValue("7d") Duration outbox,
                           @DefaultValue("30d") Duration processedEvents,
                           @DefaultValue("5000") int batchSize) {

    RetentionProperties {
        if (!outbox.isPositive() || !processedEvents.isPositive() || batchSize < 1) {
            throw new IllegalArgumentException("oms.retention values must be positive");
        }
    }
}
