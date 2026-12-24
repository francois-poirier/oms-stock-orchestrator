package com.retail.oms.application.exception;

import org.jspecify.annotations.Nullable;

public class SourcingUnavailableException extends TransientFailureException {
    public SourcingUnavailableException(String message, @Nullable Throwable cause) {
        super(message, cause);
    }
}
