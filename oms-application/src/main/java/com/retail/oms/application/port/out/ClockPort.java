package com.retail.oms.application.port.out;

import java.time.Instant;

/** Database time, the only reference for reservation expiration (BR-012). */
public interface ClockPort {
    Instant now();
}
