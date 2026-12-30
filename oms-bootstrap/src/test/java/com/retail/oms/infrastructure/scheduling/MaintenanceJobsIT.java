package com.retail.oms.infrastructure.scheduling;

import com.retail.oms.it.IntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import static org.assertj.core.api.Assertions.assertThat;

class MaintenanceJobsIT extends IntegrationTest {
    @Autowired
    private MaintenanceJobs jobs;

    private void lockHeldElsewhere(boolean held) {
        String until = held ? "+ interval '1 hour'" : "- interval '1 second'";
        jdbc.sql("""
                INSERT INTO shedlock (name, lock_until, locked_at, locked_by)
                VALUES ('releaseExpiredSoftReservations', timezone('utc', now()) %1$s, timezone('utc', now()), 'other-pod')
                ON CONFLICT (name) DO UPDATE SET lock_until = timezone('utc', now()) %1$s""".formatted(until)).update();
    }

    @Test
    void expiresReservationsOnlyWhileHoldingTheClusterLock() {
        stock("A", MADRID, 5);
        var group = reserve("o", "A", 2);
        passDeadline(group);

        lockHeldElsewhere(true);
        jobs.releaseExpiredReservations();
        assertThat(statusOf(group)).isEqualTo("SOFT");

        lockHeldElsewhere(false);
        jobs.releaseExpiredReservations();
        assertThat(statusOf(group)).isEqualTo("EXPIRED");
        assertThat(reserved("A", MADRID)).isZero();
    }

    @Test
    void releasesConfirmedReservationsThatWereNeverShipped() {
        stock("A", MADRID, 5);
        var group = reserve("o", "A", 2);
        jdbc.sql("UPDATE stock_reservations SET status = 'HARD', expires_at = NULL").update();
        jobs.timeOutStaleAllocations();
        assertThat(statusOf(group)).isEqualTo("HARD");

        jdbc.sql("UPDATE stock_reservations SET updated_at = now() - interval '15 days'").update();
        jobs.timeOutStaleAllocations();
        assertThat(statusOf(group)).isEqualTo("ALLOCATION_TIMED_OUT");
        assertThat(events("FulfillmentException")).isEqualTo(1);
    }

    @Test
    void purgesOnlyRecordsPastTheirRetention() {
        // More old events than one batch holds.
        jdbc.sql("""
                INSERT INTO outbox_events (event_id, aggregate_type, aggregate_id, event_type, event_version, payload,
                    occurred_at, created_at)
                SELECT gen_random_uuid(), 'stock', 'k', 'Old', 1, CAST('{}' AS jsonb), now(), now() - interval '8 days'
                FROM generate_series(1, 5001)
                UNION ALL SELECT gen_random_uuid(), 'stock', 'k', 'Recent', 1, CAST('{}' AS jsonb), now(), now() - interval '6 days'
                """).update();
        jdbc.sql("""
                INSERT INTO processed_events (event_id, consumer_name, event_type, processed_at)
                VALUES (gen_random_uuid(), 'c', 'Old', now() - interval '31 days'),
                       (gen_random_uuid(), 'c', 'Recent', now() - interval '29 days')""").update();
        jdbc.sql("""
                INSERT INTO idempotency_keys (idempotency_key, operation, request_hash, expires_at)
                VALUES ('expired', 'o', 'h', now() - interval '1 second'),
                       ('live', 'o', 'h', now() + interval '1 hour')""").update();

        jobs.purgeExpiredRecords();

        assertThat(jdbc.sql("SELECT event_type FROM outbox_events").query(String.class).list())
                .containsExactly("Recent");
        assertThat(jdbc.sql("SELECT event_type FROM processed_events").query(String.class).list())
                .containsExactly("Recent");
        assertThat(jdbc.sql("SELECT idempotency_key FROM idempotency_keys").query(String.class).list())
                .containsExactly("live");
    }
}
