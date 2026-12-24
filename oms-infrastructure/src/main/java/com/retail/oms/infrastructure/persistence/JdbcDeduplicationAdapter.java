package com.retail.oms.infrastructure.persistence;

import com.retail.oms.application.model.EventMetadata;
import com.retail.oms.application.port.out.IdempotencyPort;
import com.retail.oms.application.port.out.ProcessedEventPort;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.Duration;
import java.util.Optional;

/** Unique keys that make events and commands take effect once. */
@Repository
class JdbcDeduplicationAdapter implements ProcessedEventPort, IdempotencyPort {
    private final JdbcClient jdbc;
    private final String consumerName;

    JdbcDeduplicationAdapter(JdbcClient jdbc, @Value("${spring.application.name}") String consumerName) {
        this.jdbc = jdbc;
        this.consumerName = consumerName;
    }

    @Override
    public boolean register(EventMetadata event) {
        return jdbc.sql("""
                        INSERT INTO processed_events (event_id, consumer_name, event_type)
                        VALUES (:id, :consumer, :type) ON CONFLICT DO NOTHING
                        """)
                .param("id", event.eventId()).param("consumer", consumerName).param("type", event.eventType())
                .update() == 1;
    }

    @Override
    public Optional<Entry> find(String key) {
        return jdbc.sql("""
                        SELECT operation, request_hash, resource_id FROM idempotency_keys
                        WHERE idempotency_key = :key AND expires_at > CURRENT_TIMESTAMP
                        """)
                .param("key", key)
                .query((rs, n) -> new Entry(rs.getString(1), rs.getString(2), rs.getString(3)))
                .optional();
    }

    @Override
    public boolean claim(String key, String operation, String requestHash, Duration timeToLive) {
        // Takes over an expired key; blocks while a concurrent request holds an uncommitted claim.
        return jdbc.sql("""
                        INSERT INTO idempotency_keys AS k (idempotency_key, operation, request_hash, expires_at)
                        VALUES (:key, :operation, :hash, CURRENT_TIMESTAMP + make_interval(secs => :ttl))
                        ON CONFLICT (idempotency_key) DO UPDATE
                        SET operation = EXCLUDED.operation, request_hash = EXCLUDED.request_hash, resource_id = NULL,
                            created_at = CURRENT_TIMESTAMP, expires_at = EXCLUDED.expires_at
                        WHERE k.expires_at <= CURRENT_TIMESTAMP
                        """)
                .param("key", key).param("operation", operation).param("hash", requestHash)
                .param("ttl", (double) timeToLive.toSeconds())
                .update() == 1;
    }

    @Override
    public void complete(String key, String resourceId) {
        jdbc.sql("UPDATE idempotency_keys SET resource_id = :resourceId WHERE idempotency_key = :key")
                .param("resourceId", resourceId).param("key", key).update();
    }
}
