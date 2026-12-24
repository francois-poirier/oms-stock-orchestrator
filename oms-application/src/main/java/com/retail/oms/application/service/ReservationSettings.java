package com.retail.oms.application.service;

import com.retail.oms.domain.model.QuarantinePolicy;

import java.time.Duration;

public record ReservationSettings(Duration softTtl, int expiryBatchSize, Duration idempotencyRetention,
                                  QuarantinePolicy quarantinePolicy, long quarantineThreshold, int maxResourcingAttempts,
                                  Duration sagaResumeDelay, Duration hardAllocationTtl) {
    public ReservationSettings {
        if (!softTtl.isPositive() || !idempotencyRetention.isPositive() || expiryBatchSize < 1
                || maxResourcingAttempts < 1 || sagaResumeDelay.isNegative()
                || quarantineThreshold < 0 || hardAllocationTtl.compareTo(softTtl) <= 0) {
            throw new IllegalArgumentException("invalid reservation settings");
        }
    }
}
