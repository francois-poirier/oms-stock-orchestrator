package com.retail.oms.application.port.out;

import com.retail.oms.application.model.AtpEntry;
import com.retail.oms.domain.model.Sku;

import java.util.List;

/**
 * Low-latency ATP read model. Methods throw
 * {@link com.retail.oms.application.exception.ProjectionUnavailableException} when it cannot be reached.
 */
public interface AvailabilityProjectionPort {

    List<AtpEntry> findBySku(Sku sku);

    /** Atomically stores the entry unless a same or newer version is present. */
    void putIfNewer(AtpEntry entry);
}
