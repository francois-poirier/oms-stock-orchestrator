package com.retail.oms.it;

import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** Inspecting and replaying dead letters through the management endpoint. */
class DeadLetterReplayIT extends IntegrationTest {
    private static final Duration PATIENCE = Duration.ofSeconds(30);

    @Autowired
    private KafkaTemplate<Object, Object> kafka;

    private static RequestPostProcessor scope(String scope) {
        return jwt().authorities(new SimpleGrantedAuthority("SCOPE_" + scope));
    }

    private static String event(UUID id, String type, String payload) {
        return "{\"eventId\":\"%s\",\"eventType\":\"%s\",\"eventVersion\":1,\"payload\":%s}".formatted(id, type, payload);
    }

    /** The dead letter containing the text, once it has arrived. */
    private Map<String, Object> deadLetter(String topic, String text) {
        return await().atMost(PATIENCE).pollInterval(Duration.ofMillis(500)).until(() -> {
            String body = mvc.perform(get("/actuator/deadletters/" + topic).param("limit", "100")
                            .with(scope("oms:operate")))
                    .andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
            List<Map<String, Object>> records = JsonPath.read(body, "$.records");
            return records.stream().filter(r -> ((String) r.get("message")).contains(text)).findFirst().orElse(null);
        }, java.util.Objects::nonNull);
    }

    private String replay(String topic, Map<String, Object> deadLetter) throws Exception {
        return mvc.perform(post("/actuator/deadletters/" + topic).with(scope("oms:replay"))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"partition\":%s,\"offset\":%s}"
                                .formatted(deadLetter.get("partition"), deadLetter.get("offset"))))
                .andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
    }

    @Test
    void aShipmentThatOvertookItsPaymentSucceedsOnReplayAndDeductsOnce() throws Exception {
        stock("A", MADRID, 10);
        var group = reserve("dl-1", "A", 2);
        var id = UUID.randomUUID();
        kafka.send("fulfillment.events", "dl-1", event(id, "ShipmentConfirmed", """
                {"orderId":"dl-1","sku":"A","quantity":2,"centerId":"MADRID-01","sourceVersion":2}""")).join();
        var dead = deadLetter("fulfillment.events", id.toString());
        assertThat(dead).containsEntry("eventId", id.toString()).containsEntry("eventType", "ShipmentConfirmed");
        assertThat((String) dead.get("cause")).endsWith("ReservationNotFoundException");

        assertThat(replay("fulfillment.events", dead)).contains("\"FAILED\"");
        assertThat(count("SELECT count(*) FROM processed_events")).as("a failed replay leaves no trace").isZero();

        kafka.send("payments.events", "dl-1",
                event(UUID.randomUUID(), "PaymentConfirmed", "{\"orderId\":\"dl-1\"}")).join();
        await().atMost(PATIENCE).until(() -> statusOf(group).equals("HARD"));

        assertThat(replay("fulfillment.events", dead)).contains("\"PROCESSED\"");
        assertThat(replay("fulfillment.events", dead)).contains("\"PROCESSED\"");
        assertThat(statusOf(group)).isEqualTo("FULFILLED");
        assertThat(count("SELECT physical_qty FROM inventory_stock")).isEqualTo(8);
        assertThat(events("ReservationFulfilled")).isEqualTo(1);
    }

    @Test
    void aDeadLetterOlderThanTheDeduplicationRetentionIsNotReplayed() throws Exception {
        var id = UUID.randomUUID();
        long old = System.currentTimeMillis() - Duration.ofDays(31).toMillis();
        kafka.send("payments.events-dlt", 0, old, "dl-old",
                event(id, "PaymentConfirmed", "{\"orderId\":\"dl-old\"}")).join();
        var dead = deadLetter("payments.events", id.toString());

        assertThat(replay("payments.events", dead)).contains("\"FAILED\"").contains("cannot be replayed safely");
        assertThat(count("SELECT count(*) FROM processed_events")).isZero();
    }

    @Test
    void replayingNeedsItsOwnScope() throws Exception {
        String body = "{\"partition\":0,\"offset\":0}";
        mvc.perform(get("/actuator/deadletters")).andExpect(status().isUnauthorized());
        mvc.perform(get("/actuator/deadletters").with(scope("oms:replay"))).andExpect(status().isForbidden());
        mvc.perform(post("/actuator/deadletters/payments.events").with(scope("oms:operate"))
                .contentType(MediaType.APPLICATION_JSON).content(body)).andExpect(status().isForbidden());
    }

    @Test
    void invalidRequestsAreRejected() throws Exception {
        mvc.perform(get("/actuator/deadletters").with(scope("oms:operate"))).andExpect(status().isOk());
        mvc.perform(get("/actuator/deadletters/other.topic").with(scope("oms:operate")))
                .andExpect(status().isBadRequest());
        mvc.perform(get("/actuator/deadletters/payments.events").param("limit", "101").with(scope("oms:operate")))
                .andExpect(status().isBadRequest());
        mvc.perform(post("/actuator/deadletters/payments.events").with(scope("oms:replay"))
                        .contentType(MediaType.APPLICATION_JSON).content("{\"partition\":0,\"offset\":999999}"))
                .andExpect(status().isBadRequest());
    }
}
