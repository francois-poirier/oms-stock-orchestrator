package com.retail.oms.domain.model;

import com.retail.oms.domain.exception.InvalidValueException;

/** A strictly positive number of units (FR-RSV-009). */
public record Quantity(long value) {
    public Quantity {
        if (value <= 0) {
            throw new InvalidValueException("quantity must be greater than zero, was " + value);
        }
    }
}
