package com.retail.oms.infrastructure.observability;

import com.retail.oms.application.port.out.MetricsPort;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

import java.util.Locale;

@Component
class MicrometerMetricsAdapter implements MetricsPort {
    private final MeterRegistry registry;

    MicrometerMetricsAdapter(MeterRegistry registry, JdbcClient jdbc) {
        this.registry = registry;
        gauge(jdbc, "oms.reservations.expiry.backlog", """
                SELECT count(*) FROM stock_reservations WHERE status = 'SOFT' AND expires_at < CURRENT_TIMESTAMP""");
        gauge(jdbc, "oms.reservations.expiry.oldest.seconds", """
                SELECT COALESCE(EXTRACT(EPOCH FROM CURRENT_TIMESTAMP - min(expires_at)), 0) FROM stock_reservations
                WHERE status = 'SOFT' AND expires_at < CURRENT_TIMESTAMP""");
        gauge(jdbc, "oms.sagas.pending", """
                SELECT (SELECT count(*) FROM fulfillment_sagas WHERE state = 'RESOURCING')
                     + (SELECT count(*) FROM late_payment_sagas WHERE state = 'RESERVING')""");
    }

    private void gauge(JdbcClient jdbc, String name, String sql) {
        Gauge.builder(name, jdbc, j -> j.sql(sql).query(Double.class).single()).register(registry);
    }

    @Override
    public void reservationAttempt(ReservationOutcome outcome) {
        registry.counter("oms.reservations.attempts", "outcome", tag(outcome)).increment();
    }

    @Override
    public void allocationConflict() {
        registry.counter("oms.allocation.conflicts").increment();
    }

    @Override
    public void latePayment(LatePaymentOutcome outcome) {
        registry.counter("oms.payments.late", "outcome", tag(outcome)).increment();
    }

    @Override
    public void reservationsExpired(int count) {
        registry.counter("oms.reservations.expired").increment(count);
    }

    /** Alert on any increase: each one is an order that was paid but never reported as shipped. */
    @Override
    public void allocationsTimedOut(int count) {
        registry.counter("oms.reservations.allocation.timeouts").increment(count);
    }

    @Override
    public void resourcing(ResourcingOutcome outcome) {
        registry.counter("oms.resourcing", "outcome", tag(outcome)).increment();
    }

    private static String tag(Enum<?> value) {
        return value.name().toLowerCase(Locale.ROOT);
    }
}
