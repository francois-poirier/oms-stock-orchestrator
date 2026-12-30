package com.retail.oms.infrastructure.scheduling;

import com.retail.oms.application.port.in.ExpireReservationsUseCase;
import com.retail.oms.application.port.in.HandleShortPickUseCase;
import com.retail.oms.application.port.in.ProjectAvailabilityUseCase;
import com.retail.oms.application.port.in.PurgeExpiredRecordsUseCase;
import com.retail.oms.application.port.in.RecoverLatePaymentsUseCase;
import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.function.Supplier;

/** Periodic work, each job running on one instance of the cluster at a time. */
@Component
class MaintenanceJobs {
    private static final Logger log = LoggerFactory.getLogger(MaintenanceJobs.class);
    /** Bounds one run; a larger backlog continues on the next run. */
    private static final int MAX_BATCHES = 20;
    private static final int MAX_PURGE_BATCHES = 100;

    private final ExpireReservationsUseCase expiry;
    private final HandleShortPickUseCase shortPicks;
    private final RecoverLatePaymentsUseCase latePayments;
    private final ProjectAvailabilityUseCase projection;

    private final PurgeExpiredRecordsUseCase retention;

    MaintenanceJobs(ExpireReservationsUseCase expiry, HandleShortPickUseCase shortPicks,
                    RecoverLatePaymentsUseCase latePayments, ProjectAvailabilityUseCase projection,
                    PurgeExpiredRecordsUseCase retention) {
        this.retention = retention;
        this.expiry = expiry;
        this.shortPicks = shortPicks;
        this.latePayments = latePayments;
        this.projection = projection;
    }

    @Scheduled(fixedDelayString = "${oms.scheduling.expiry-interval}")
    @SchedulerLock(name = "releaseExpiredSoftReservations")
    public void releaseExpiredReservations() {
        int expired = drain(expiry::expireBatch);
        if (expired > 0) {
            log.info("Expired {} reservation lines", expired);
        }
    }

    /** Safety net for shipments nobody reported. */
    @Scheduled(fixedDelayString = "${oms.scheduling.allocation-timeout-interval}")
    @SchedulerLock(name = "timeOutStaleAllocations")
    public void timeOutStaleAllocations() {
        int released = drain(expiry::timeOutStaleAllocations);
        if (released > 0) {
            log.error("Released {} confirmed reservation lines that were never reported as shipped", released);
        }
    }

    private static int drain(Supplier<ExpireReservationsUseCase.BatchResult> job) {
        ExpireReservationsUseCase.BatchResult result;
        int total = 0;
        int batches = 0;
        do {
            result = job.get();
            result.failures().forEach(f -> log.error("Could not release reservation {}", f.reservationId(), f.cause()));
            total += result.expired();
        } while (result.fullBatch() && result.expired() > 0 && ++batches < MAX_BATCHES);
        return total;
    }

    @Scheduled(fixedDelayString = "${oms.scheduling.saga-recovery-interval}")
    @SchedulerLock(name = "resumePendingSagas")
    public void resumePendingSagas() {
        int finished = shortPicks.resumePending() + latePayments.resumePending();
        if (finished > 0) {
            log.info("Finished {} pending sagas", finished);
        }
    }

    @Scheduled(fixedDelayString = "${oms.scheduling.retention-interval}")
    @SchedulerLock(name = "purgeExpiredRecords", lockAtMostFor = "PT30M")
    public void purgeExpiredRecords() {
        int outbox = purge(retention::purgeOutbox);
        int processed = purge(retention::purgeProcessedEvents);
        int keys = purge(retention::purgeIdempotencyKeys);
        if (outbox + processed + keys > 0) {
            log.info("Purged {} outbox events, {} processed events and {} idempotency keys", outbox, processed, keys);
        }
    }

    private static int purge(Supplier<PurgeExpiredRecordsUseCase.Batch> job) {
        PurgeExpiredRecordsUseCase.Batch batch;
        int total = 0;
        int batches = 0;
        do {
            batch = job.get();
            total += batch.deleted();
        } while (batch.full() && ++batches < MAX_PURGE_BATCHES);
        return total;
    }

    @Scheduled(fixedDelayString = "${oms.scheduling.projection-rebuild-interval}")
    @SchedulerLock(name = "rebuildAtpProjection", lockAtMostFor = "PT30M")
    public void rebuildProjection() {
        log.info("Reconciled {} stock positions into the ATP projection", projection.rebuild());
    }
}
