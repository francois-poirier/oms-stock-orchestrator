package com.retail.oms.infrastructure.persistence;

import com.retail.oms.application.port.out.RetentionPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.Duration;

/** Rows locked by a running transaction are skipped and picked up by a later run. */
@Repository
class JdbcRetentionAdapter implements RetentionPort {
    private final JdbcClient jdbc;

    JdbcRetentionAdapter(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public int deleteOutboxEvents(Duration olderThan, int limit) {
        return jdbc.sql("""
                        DELETE FROM outbox_events WHERE event_id IN (
                            SELECT event_id FROM outbox_events
                            WHERE created_at < CURRENT_TIMESTAMP - make_interval(secs => :age)
                            ORDER BY created_at LIMIT :limit FOR UPDATE SKIP LOCKED)
                        """)
                .param("age", (double) olderThan.toSeconds()).param("limit", limit).update();
    }

    @Override
    public int deleteProcessedEvents(Duration olderThan, int limit) {
        return jdbc.sql("""
                        DELETE FROM processed_events WHERE event_id IN (
                            SELECT event_id FROM processed_events
                            WHERE processed_at < CURRENT_TIMESTAMP - make_interval(secs => :age)
                            ORDER BY processed_at LIMIT :limit FOR UPDATE SKIP LOCKED)
                        """)
                .param("age", (double) olderThan.toSeconds()).param("limit", limit).update();
    }

    @Override
    public int deleteExpiredIdempotencyKeys(int limit) {
        return jdbc.sql("""
                        DELETE FROM idempotency_keys WHERE idempotency_key IN (
                            SELECT idempotency_key FROM idempotency_keys WHERE expires_at <= CURRENT_TIMESTAMP
                            ORDER BY expires_at LIMIT :limit FOR UPDATE SKIP LOCKED)
                        """)
                .param("limit", limit).update();
    }
}
