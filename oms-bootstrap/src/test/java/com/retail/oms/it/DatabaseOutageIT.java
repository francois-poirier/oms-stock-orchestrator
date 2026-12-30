package com.retail.oms.it;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.testcontainers.postgresql.PostgreSQLContainer;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

/** The database disappearing or dropping a connection, as during a failover. */
class DatabaseOutageIT extends IntegrationTest {
    @Autowired
    private PostgreSQLContainer database;
    @Autowired
    private DataSource dataSource;
    @Autowired
    private KafkaTemplate<Object, Object> kafka;

    private int createThroughApi(String key) throws Exception {
        return mvc.perform(post("/api/v1/reservations")
                        .with(jwt().authorities(new SimpleGrantedAuthority("SCOPE_reservations:write")))
                        .header("Idempotency-Key", key).contentType(MediaType.APPLICATION_JSON).content("""
                                {"cartId":"c","orderId":"%s","items":[{"sku":"A","quantity":1}],
                                 "destination":{"country":"ES","postalCode":"28001"}}""".formatted(key)))
                .andReturn().getResponse().getStatus();
    }

    @Test
    void requestsFailAsUnavailableInBoundedTimeAndSucceedAfterwards() throws Exception {
        stock("A", MADRID, 5);

        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Faults.whileFrozen(database, () -> {
                var request = executor.submit(() -> createThroughApi("db-down"));
                assertThat(request.get(30, TimeUnit.SECONDS)).isEqualTo(503);
            });
        }

        await().atMost(Duration.ofSeconds(30)).until(() -> createThroughApi("db-down") == 201);
        assertThat(reserved("A", MADRID)).isEqualTo(1);
    }

    @Test
    void anEventWhoseConnectionIsKilledMidTransactionTakesEffectOnce() throws Exception {
        stock("A", MADRID, 5);
        var group = reserve("db-kill", "A", 1);

        try (var blocker = dataSource.getConnection()) {
            blocker.setAutoCommit(false);
            blocker.createStatement().execute("SELECT 1 FROM stock_reservations FOR UPDATE");
            kafka.send("payments.events", "db-kill", payment("db-kill")).join();
            // The pool may still be replacing the connections lost in the other test, so failed attempts are retried.
            await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(100)).ignoreExceptions().until(() -> count("""
                    SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
                    WHERE wait_event_type = 'Lock' AND datname = current_database()""") == 1);
            blocker.rollback();
        }

        await().atMost(Duration.ofSeconds(30)).until(() -> statusOf(group).equals("HARD"));
        assertThat(events("OrderReadyForPicking")).isEqualTo(1);
    }

    private static String payment(String order) {
        return ("{\"eventId\":\"%s\",\"eventType\":\"PaymentConfirmed\",\"eventVersion\":1,"
                + "\"payload\":{\"orderId\":\"%s\"}}").formatted(UUID.randomUUID(), order);
    }
}
