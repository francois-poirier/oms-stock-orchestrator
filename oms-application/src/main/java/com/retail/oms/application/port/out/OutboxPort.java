package com.retail.oms.application.port.out;

import com.retail.oms.domain.event.DomainEvent;
import org.jspecify.annotations.Nullable;

import java.util.UUID;

/** Stores events in the caller's transaction; CDC publishes them after commit. */
public interface OutboxPort {
    void append(DomainEvent event, Trace trace);

    /** @param causationId the event that caused this one, if any */
    record Trace(String correlationId, @Nullable UUID causationId) {
    }
}
