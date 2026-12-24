package com.retail.oms.application.exception;

import org.jspecify.annotations.Nullable;

public class ProjectionUnavailableException extends TransientFailureException {
    public ProjectionUnavailableException(String message, @Nullable Throwable cause) {
        super(message, cause);
    }
}
