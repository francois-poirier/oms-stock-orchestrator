package com.retail.oms.application.port.in;

import com.retail.oms.application.model.AtpEntry;

public interface ProjectAvailabilityUseCase {

    /** Applies one ATP change unless the projection already holds a newer version. */
    void project(AtpEntry entry);

    /** Rebuilds the whole projection from authoritative stock. Returns the number of positions written. */
    long rebuild();
}
