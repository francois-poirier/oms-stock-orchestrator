package com.retail.oms.it;

import com.retail.oms.application.port.in.CreateReservationUseCase;
import com.retail.oms.application.port.out.SourcingPort;
import com.retail.oms.domain.model.Destination;
import com.retail.oms.domain.model.Quantity;
import com.retail.oms.domain.model.ReservationGroup;
import com.retail.oms.domain.model.Sku;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Runs the whole application against real PostgreSQL, Kafka and Redis. Subclasses share one context. */
@SpringBootTest(properties = {
        "oms.kafka.create-topics=true",
        "oms.kafka.retry.delay-ms=100", "oms.kafka.retry.max-delay-ms=500", "oms.kafka.retry.jitter-ms=10",
        "oms.availability.center-cache-ttl=0s",
        "oms.scheduling.expiry-interval=1h", "oms.scheduling.saga-recovery-interval=1h",
        "oms.scheduling.allocation-timeout-interval=1h",
        "oms.scheduling.projection-rebuild-interval=1h", "oms.scheduling.retention-interval=1h"})
@AutoConfigureMockMvc
@Import(ContainersConfiguration.class)
public abstract class IntegrationTest {
    protected static final String MADRID = "MADRID-01";
    protected static final String CENTRAL = "ALMACEN-CENTRAL";

    @Autowired
    protected MockMvc mvc;
    @Autowired
    protected JdbcClient jdbc;
    @Autowired
    protected StringRedisTemplate redis;
    @Autowired
    protected CreateReservationUseCase createReservation;
    @Autowired
    protected SourcingPort sourcing;

    @BeforeEach
    void cleanState() {
        jdbc.sql("""
                TRUNCATE fulfillment_centers, inventory_stock, fulfillment_sagas, late_payment_sagas, stock_reservations, outbox_events,
                    processed_events, idempotency_keys""").update();
        // The first connection can miss the short production timeouts while every consumer is still starting.
        await().atMost(Duration.ofSeconds(30)).ignoreExceptions()
                .untilAsserted(() -> redis.delete(redis.keys("oms:atp:*")));
        ((FaultySourcing) sourcing).failuresLeft.set(0);
        jdbc.sql("""
                INSERT INTO fulfillment_centers (center_id, fulfillment_type, country, postal_code)
                VALUES ('MADRID-01', 'SHIP_FROM_STORE', 'ES', '28001'),
                       ('ALMACEN-CENTRAL', 'SHIP_FROM_WAREHOUSE', 'ES', '50001')""").update();
    }

    /** Whatever a test did, reserved stock must equal the sum of the active reservations. */
    @AfterEach
    void reservedStockMatchesActiveReservations() {
        assertThat(count("""
                SELECT count(*) FROM inventory_stock s
                WHERE s.reserved_qty <> (SELECT COALESCE(sum(r.quantity), 0) FROM stock_reservations r
                    WHERE r.sku = s.sku AND r.center_id = s.center_id AND r.status IN ('SOFT', 'HARD'))"""))
                .as("stock rows whose reserved quantity does not match their active reservations").isZero();
    }

    protected void stock(String sku, String center, long physical) {
        jdbc.sql("INSERT INTO inventory_stock (sku, center_id, physical_qty) VALUES (?, ?, ?)")
                .params(sku, center, physical).update();
    }

    protected ReservationGroup reserve(String order, String sku, long quantity) {
        return createReservation.create(new CreateReservationUseCase.Command(UUID.randomUUID().toString(), order, null,
                List.of(new CreateReservationUseCase.Line(new Sku(sku), new Quantity(quantity))),
                new Destination("ES", "28001"), "corr")).group();
    }

    protected void passDeadline(ReservationGroup group) {
        jdbc.sql("UPDATE stock_reservations SET expires_at = now() - interval '1 second' WHERE group_id = ?")
                .param(group.id().value()).update();
    }

    protected String statusOf(ReservationGroup group) {
        return jdbc.sql("SELECT status FROM stock_reservations WHERE group_id = ?").param(group.id().value())
                .query(String.class).single();
    }

    protected long reserved(String sku, String center) {
        return jdbc.sql("SELECT reserved_qty FROM inventory_stock WHERE sku = ? AND center_id = ?")
                .params(sku, center).query(Long.class).single();
    }

    protected long events(String type) {
        return jdbc.sql("SELECT count(*) FROM outbox_events WHERE event_type = ?").param(type).query(Long.class).single();
    }

    protected long count(String sql) {
        return jdbc.sql(sql).query(Long.class).single();
    }

    /** Runs all tasks at the same moment and returns their results. */
    protected static <T> List<T> simultaneously(List<Callable<T>> tasks) throws Exception {
        var barrier = new CyclicBarrier(tasks.size());
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<T>> futures = tasks.stream().map(t -> executor.submit(() -> {
                barrier.await();
                return t.call();
            })).toList();
            var results = new ArrayList<T>();
            for (Future<T> f : futures) {
                results.add(f.get());
            }
            return results;
        }
    }
}
