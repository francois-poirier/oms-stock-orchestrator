package com.retail.oms.application.model;

import java.util.UUID;

/** Identity of a consumed event, used for deduplication and tracing. */
public record EventMetadata(UUID eventId, String eventType, String correlationId) {
}
