package com.retail.oms.domain.model;

/** What a short pick makes unsellable at the failed center. */
public enum QuarantinePolicy {
    /** The whole SKU-center balance, until an authorized correction releases it. */
    BLOCK_ALL,
    /** Only the units reported missing. */
    MISSING_UNITS,
    /** Missing units while plenty of stock remains sellable, the whole balance once little does. */
    BY_REMAINING_STOCK;

    /** The balance is blocked when at most this many units would remain sellable. */
    public long blockAtOrBelow(long configuredThreshold) {
        return switch (this) {
            case BLOCK_ALL -> Long.MAX_VALUE;
            case MISSING_UNITS -> Long.MIN_VALUE;
            case BY_REMAINING_STOCK -> configuredThreshold;
        };
    }
}
