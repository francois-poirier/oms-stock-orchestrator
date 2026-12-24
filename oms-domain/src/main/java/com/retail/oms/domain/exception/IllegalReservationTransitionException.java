package com.retail.oms.domain.exception;

public class IllegalReservationTransitionException extends DomainException {
    public IllegalReservationTransitionException(String message) {
        super(message);
    }
}
