package com.retail.oms.domain.model;

import com.retail.oms.domain.exception.InvalidValueException;
import org.jspecify.annotations.Nullable;

final class Identifiers {
    static final int MAX_LENGTH = 100;

    private Identifiers() {
    }

    static String requireValid(String name, @Nullable String value) {
        if (value == null || value.isBlank()) {
            throw new InvalidValueException(name + " must not be blank");
        }
        if (value.length() > MAX_LENGTH) {
            throw new InvalidValueException(name + " must not exceed " + MAX_LENGTH + " characters");
        }
        return value;
    }
}
