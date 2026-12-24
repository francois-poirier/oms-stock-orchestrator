package com.retail.oms.domain.exception;

public class IdempotencyKeyReusedException extends DomainException {
    public IdempotencyKeyReusedException(String message) {
        super(message);
    }
}
