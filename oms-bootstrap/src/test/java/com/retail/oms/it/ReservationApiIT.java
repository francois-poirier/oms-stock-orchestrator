package com.retail.oms.it;

import io.github.resilience4j.bulkhead.Bulkhead;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.notNullValue;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class ReservationApiIT extends IntegrationTest {
    private static final RequestPostProcessor CHANNEL = jwt().authorities(
            new SimpleGrantedAuthority("SCOPE_reservations:write"), new SimpleGrantedAuthority("SCOPE_reservations:cancel"));

    @BeforeEach
    void stock() {
        stock("SKU-001", MADRID, 5);
        stock("SKU-002", MADRID, 5);
    }

    private static String body(String items) {
        return """
                {"cartId":"cart-123","orderId":"order-456","items":[%s],
                 "destination":{"country":"ES","postalCode":"28001"}}""".formatted(items);
    }

    private static String item(String sku, long quantity) {
        return "{\"sku\":\"%s\",\"quantity\":%d}".formatted(sku, quantity);
    }

    private ResultActions create(String key, String body) throws Exception {
        return mvc.perform(post("/api/v1/reservations").with(CHANNEL).header("Idempotency-Key", key)
                .contentType(MediaType.APPLICATION_JSON).content(body));
    }

    @Autowired
    private Bulkhead admission;

    @Test
    void rejectsReservationsBeyondTheConcurrencyLimitAndAcceptsThemAfterwards() throws Exception {
        int permits = 0;
        while (admission.tryAcquirePermission()) {
            permits++;
        }
        try {
            create("busy", body(item("SKU-001", 1)))
                    .andExpect(status().isServiceUnavailable())
                    .andExpect(header().string("Retry-After", "1"))
                    .andExpect(jsonPath("$.code").value("OMS_SYS_001"));
            assertThat(reserved("SKU-001", MADRID)).isZero();
        } finally {
            for (int i = 0; i < permits; i++) {
                admission.onComplete();
            }
        }
        create("busy", body(item("SKU-001", 1))).andExpect(status().isCreated());
    }

    @Test
    void createsReadsAndCancelsAMultiLineReservation() throws Exception {
        String location = create("k1", body(item("SKU-001", 2) + "," + item("SKU-002", 1)))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.status").value("SOFT"))
                .andExpect(jsonPath("$.centerId").value(MADRID))
                .andExpect(jsonPath("$.expiresAt").value(notNullValue()))
                .andExpect(jsonPath("$.items.length()").value(2))
                .andReturn().getResponse().getHeader("Location");
        assertThat(reserved("SKU-001", MADRID)).isEqualTo(2);
        assertThat(events("StockReserved")).isEqualTo(2);

        mvc.perform(get(location).with(CHANNEL)).andExpect(status().isOk())
                .andExpect(jsonPath("$.orderId").value("order-456"));
        for (String key : new String[]{"c1", "c1", "c2"}) {
            mvc.perform(post(location + "/cancel").with(CHANNEL).header("Idempotency-Key", key))
                    .andExpect(status().isOk()).andExpect(jsonPath("$.status").value("CANCELLED"));
        }
        assertThat(reserved("SKU-001", MADRID)).isZero();
        assertThat(events("StockReleased")).isEqualTo(2);
    }

    @Test
    void replaysTheSameRequestAndRejectsAReusedKey() throws Exception {
        create("k", body(item("SKU-001", 1))).andExpect(status().isCreated());
        create("k", body(item("SKU-001", 1))).andExpect(status().isOk());
        assertThat(reserved("SKU-001", MADRID)).isEqualTo(1);
        create("k", body(item("SKU-001", 2))).andExpect(status().is(422))
                .andExpect(jsonPath("$.code").value("OMS_REQ_002"));
    }

    @Test
    void insufficientStockIsAProblemAndLeavesNothingBehind() throws Exception {
        mvc.perform(post("/api/v1/reservations").with(CHANNEL).header("Idempotency-Key", "k")
                        .header("X-Correlation-Id", "trace-7").contentType(MediaType.APPLICATION_JSON)
                        .content(body(item("SKU-001", 1) + "," + item("SKU-002", 99))))
                .andExpect(status().isConflict())
                .andExpect(header().string("X-Correlation-Id", "trace-7"))
                .andExpect(header().string("Content-Type", "application/problem+json"))
                .andExpect(jsonPath("$.code").value("OMS_STOCK_001"))
                .andExpect(jsonPath("$.instance").value("/api/v1/reservations"))
                .andExpect(jsonPath("$.correlationId").value("trace-7"));
        assertThat(count("SELECT count(*) FROM outbox_events")).isZero();
        assertThat(count("SELECT count(*) FROM stock_reservations")).isZero();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{}", "not json",
            "{\"cartId\":\"c\",\"items\":[],\"destination\":{\"country\":\"ES\",\"postalCode\":\"1\"}}",
            "{\"cartId\":\"c\",\"items\":[{\"sku\":\"SKU-001\",\"quantity\":0}],\"destination\":{\"country\":\"ES\",\"postalCode\":\"1\"}}",
            "{\"cartId\":\"c\",\"items\":[{\"sku\":\"SKU-001\",\"quantity\":-1}],\"destination\":{\"country\":\"ES\",\"postalCode\":\"1\"}}",
            "{\"items\":[{\"sku\":\"SKU-001\",\"quantity\":1}],\"destination\":{\"country\":\"ES\",\"postalCode\":\"1\"}}",
            "{\"cartId\":\"c\",\"items\":[{\"sku\":\"SKU-001\",\"quantity\":1}]}"})
    void rejectsInvalidRequests(String body) throws Exception {
        create("k", body).andExpect(status().isBadRequest()).andExpect(jsonPath("$.code").value("OMS_REQ_001"));
    }

    @Test
    void reportsUnknownResourcesAndMissingKeys() throws Exception {
        create("k", body(item("NOPE", 1))).andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("OMS_STOCK_002"));
        mvc.perform(get("/api/v1/reservations/" + UUID.randomUUID()).with(CHANNEL)).andExpect(status().isNotFound());
        mvc.perform(get("/api/v1/reservations/not-a-uuid").with(CHANNEL)).andExpect(status().isBadRequest());
        mvc.perform(post("/api/v1/reservations").with(CHANNEL).contentType(MediaType.APPLICATION_JSON)
                .content(body(item("SKU-001", 1)))).andExpect(status().isBadRequest());
    }

    @Test
    void unavailableSourcingIsA503AndTheKeyStaysUsable() throws Exception {
        ((FaultySourcing) sourcing).failuresLeft.set(1);
        create("k", body(item("SKU-001", 1))).andExpect(status().isServiceUnavailable());
        create("k", body(item("SKU-001", 1))).andExpect(status().isCreated());
    }

    @Test
    void requiresATokenWithTheRightScope() throws Exception {
        String path = "/api/v1/reservations/" + UUID.randomUUID() + "/cancel";
        mvc.perform(post(path).header("Idempotency-Key", "k")).andExpect(status().isUnauthorized())
                .andExpect(header().string("WWW-Authenticate", "Bearer"))
                .andExpect(jsonPath("$.code").value("OMS_SEC_001"));
        mvc.perform(post(path).with(jwt()).header("Idempotency-Key", "k")).andExpect(status().isForbidden())
                .andExpect(jsonPath("$.code").value("OMS_SEC_002"));
        mvc.perform(get("/actuator/metrics").with(jwt())).andExpect(status().isForbidden());
        mvc.perform(get("/actuator/health/readiness")).andExpect(status().isOk());
    }
}
