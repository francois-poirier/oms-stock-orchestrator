package com.retail.oms.infrastructure.persistence;

import com.retail.oms.application.port.out.ClockPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.OffsetDateTime;

@Component
class DatabaseClock implements ClockPort {
    private final JdbcClient jdbc;

    DatabaseClock(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public Instant now() {
        // clock_timestamp() advances during a transaction, so time spent waiting for a row lock is counted.
        return jdbc.sql("SELECT clock_timestamp()").query(OffsetDateTime.class).single().toInstant();
    }
}
