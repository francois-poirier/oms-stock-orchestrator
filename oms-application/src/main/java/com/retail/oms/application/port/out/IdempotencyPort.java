package com.retail.oms.application.port.out;

import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.Optional;

public interface IdempotencyPort {

    Optional<Entry> find(String key);

    /** Claims the key in the current transaction. False when another request owns it; waits for one in flight. */
    boolean claim(String key, String operation, String requestHash, Duration timeToLive);

    void complete(String key, String resourceId);

    record Entry(String operation, String requestHash, @Nullable String resourceId) {
    }
}
