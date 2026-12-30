package com.retail.oms.infrastructure.web;

import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

/**
 * Limits how many reservations are created at once. Each one takes a database connection several times, so letting
 * all of them queue for the pool wastes work on requests that fail at a later step, and the queue never drains.
 */
@Configuration(proxyBeanMethods = false)
class ReservationAdmission {

    @Bean
    Bulkhead reservationBulkhead(@Value("${oms.web.reservations.max-concurrent}") int maxConcurrent,
                                 @Value("${oms.web.reservations.max-wait}") Duration maxWait) {
        return Bulkhead.of("reservations", BulkheadConfig.custom()
                .maxConcurrentCalls(maxConcurrent)
                .maxWaitDuration(maxWait)
                .build());
    }
}
