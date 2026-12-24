package com.retail.oms.domain.model;

public record Sku(String value) implements Comparable<Sku> {
    public Sku {
        value = Identifiers.requireValid("sku", value);
    }

    @Override
    public int compareTo(Sku other) {
        return value.compareTo(other.value);
    }
}
