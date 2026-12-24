package com.retail.oms.domain.exception;

/** A business failure. Retrying the same command without a state change cannot succeed. */
public abstract class DomainException extends RuntimeException {
    protected DomainException(String message) {
        super(message);
    }
}
