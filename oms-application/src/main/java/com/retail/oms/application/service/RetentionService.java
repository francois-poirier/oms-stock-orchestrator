package com.retail.oms.application.service;

import com.retail.oms.application.port.in.PurgeExpiredRecordsUseCase;
import com.retail.oms.application.port.out.RetentionPort;

import java.time.Duration;

public final class RetentionService implements PurgeExpiredRecordsUseCase {
    private final RetentionPort records;
    private final Duration outboxRetention;
    private final Duration processedEventRetention;
    private final int batchSize;

    public RetentionService(RetentionPort records, Duration outboxRetention, Duration processedEventRetention,
                            int batchSize) {
        this.records = records;
        this.outboxRetention = outboxRetention;
        this.processedEventRetention = processedEventRetention;
        this.batchSize = batchSize;
    }

    @Override
    public Batch purgeOutbox() {
        return batch(records.deleteOutboxEvents(outboxRetention, batchSize));
    }

    @Override
    public Batch purgeProcessedEvents() {
        return batch(records.deleteProcessedEvents(processedEventRetention, batchSize));
    }

    @Override
    public Batch purgeIdempotencyKeys() {
        return batch(records.deleteExpiredIdempotencyKeys(batchSize));
    }

    private Batch batch(int deleted) {
        return new Batch(deleted, deleted == batchSize);
    }
}
