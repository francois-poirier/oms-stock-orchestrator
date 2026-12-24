package com.retail.oms.infrastructure.messaging;

import org.jspecify.annotations.Nullable;

/** A malformed or unsupported event. Retrying cannot help, so it goes straight to the dead-letter topic. */
public class InvalidEventException extends RuntimeException {
    public InvalidEventException(String message, @Nullable Throwable cause) {
        super(message, cause);
    }
}
