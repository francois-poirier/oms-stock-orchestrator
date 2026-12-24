package com.retail.oms.bootstrap;

import com.retail.oms.application.service.ReservationSettings;
import com.retail.oms.domain.model.QuarantinePolicy;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;

@ConfigurationProperties("oms.reservation")
record ReservationProperties(@DefaultValue("15m") Duration softTtl,
                             @DefaultValue("500") int expiryBatchSize,
                             @DefaultValue("24h") Duration idempotencyRetention,
                             @DefaultValue("BY_REMAINING_STOCK") QuarantinePolicy quarantinePolicy,
                             @DefaultValue("2") long quarantineThreshold,
                             @DefaultValue("10") int maxResourcingAttempts,
                             @DefaultValue("1m") Duration sagaResumeDelay,
                             @DefaultValue("14d") Duration hardAllocationTtl) {

    ReservationSettings toSettings() {
        return new ReservationSettings(softTtl, expiryBatchSize, idempotencyRetention, quarantinePolicy,
                quarantineThreshold, maxResourcingAttempts, sagaResumeDelay, hardAllocationTtl);
    }
}
