package com.retail.oms.application.exception;

import org.jspecify.annotations.Nullable;

/** An infrastructure failure that may succeed when retried, as opposed to a business failure. */
public abstract class TransientFailureException extends RuntimeException {
    protected TransientFailureException(String message, @Nullable Throwable cause) {
        super(message, cause);
    }
}
