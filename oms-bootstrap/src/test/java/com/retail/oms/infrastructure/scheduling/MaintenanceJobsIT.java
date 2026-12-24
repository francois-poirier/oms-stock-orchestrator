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
}
