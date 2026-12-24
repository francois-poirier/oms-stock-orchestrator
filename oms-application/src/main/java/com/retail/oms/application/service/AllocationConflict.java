package com.retail.oms.application.service;

/** Rolls back a partially allocated center so that the next candidate starts clean. */
final class AllocationConflict extends RuntimeException {
    AllocationConflict() {
        super(null, null, false, false);
    }
}
