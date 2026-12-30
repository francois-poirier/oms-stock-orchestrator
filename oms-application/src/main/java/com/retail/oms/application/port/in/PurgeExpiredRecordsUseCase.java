package com.retail.oms.application.port.in;

/** Deletes technical records that are no longer needed, one bounded batch per call. */
public interface PurgeExpiredRecordsUseCase {

    /** Published events older than their retention. */
    Batch purgeOutbox();

    /** Deduplication records older than their retention. */
    Batch purgeProcessedEvents();

    /** Idempotency keys past their expiry. */
    Batch purgeIdempotencyKeys();

    /** @param full whether there may be more to delete */
    record Batch(int deleted, boolean full) {
    }
}
