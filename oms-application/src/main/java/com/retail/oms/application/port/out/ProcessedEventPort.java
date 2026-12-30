package com.retail.oms.application.port.out;

import com.retail.oms.application.model.EventMetadata;

public interface ProcessedEventPort {
    /** False when the event was already processed. */
    boolean register(EventMetadata event);
}
