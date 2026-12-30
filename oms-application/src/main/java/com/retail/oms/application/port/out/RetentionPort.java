package com.retail.oms.application.port.out;

import java.time.Duration;

/** Deletes old records, at most {@code limit} per call, judging age by database time. Each call commits on its own. */
public interface RetentionPort {

    int deleteOutboxEvents(Duration olderThan, int limit);

    int deleteProcessedEvents(Duration olderThan, int limit);

    int deleteExpiredIdempotencyKeys(int limit);
}
