package com.retail.oms.domain.model;

public record Destination(String country, String postalCode) {
    public Destination {
        country = Identifiers.requireValid("country", country);
        postalCode = Identifiers.requireValid("postalCode", postalCode);
    }
}
