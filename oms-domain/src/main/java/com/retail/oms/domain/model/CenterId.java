package com.retail.oms.domain.model;

public record CenterId(String value) {
    public CenterId {
        value = Identifiers.requireValid("centerId", value);
    }
}
