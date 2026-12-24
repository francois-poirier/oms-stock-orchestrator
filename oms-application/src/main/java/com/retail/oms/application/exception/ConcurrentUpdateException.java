package com.retail.oms.application.exception;

import org.jspecify.annotations.Nullable;

public class ConcurrentUpdateException extends TransientFailureException {
    public ConcurrentUpdateException(String message, @Nullable Throwable cause) {
        super(message, cause);
    }
}
