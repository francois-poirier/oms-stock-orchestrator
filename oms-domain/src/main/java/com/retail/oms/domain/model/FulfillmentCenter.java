package com.retail.oms.domain.model;

public record FulfillmentCenter(CenterId id, FulfillmentType fulfillmentType, String country, String postalCode,
                                boolean active) {

    public enum FulfillmentType {
        SHIP_FROM_STORE, SHIP_FROM_WAREHOUSE
    }

    /** Length of the shared postal-code prefix: a cheap proximity heuristic. */
    public int proximityTo(String otherPostalCode) {
        int max = Math.min(postalCode.length(), otherPostalCode.length());
        int i = 0;
        while (i < max && postalCode.charAt(i) == otherPostalCode.charAt(i)) {
            i++;
        }
        return i;
    }
}
