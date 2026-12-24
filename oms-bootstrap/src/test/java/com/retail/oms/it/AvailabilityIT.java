package com.retail.oms.it;

import com.retail.oms.application.model.AtpEntry;
import com.retail.oms.application.port.in.ProjectAvailabilityUseCase;
import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.Sku;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.web.servlet.ResultActions;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;

import java.time.Duration;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class AvailabilityIT extends IntegrationTest {
    @Autowired
    private ProjectAvailabilityUseCase projection;
    @Autowired
    private KafkaTemplate<Object, Object> kafka;
    @Autowired
    @Qualifier("redis")
    private GenericContainer<?> redisContainer;

    private ResultActions query(String sku, long quantity) throws Exception {
        return mvc.perform(get("/api/v1/availability").with(jwt())
                .param("sku", sku).param("quantity", Long.toString(quantity)).param("postalCode", "28001"));
    }

    @Test
    void rebuildsALostProjectionAndRanksCentersByProximity() throws Exception {
        stock("A", MADRID, 4);
        stock("A", CENTRAL, 8);
        query("A", 1).andExpect(status().isServiceUnavailable()); // unknown to Redis, but not an unknown SKU
        projection.rebuild();
        query("A", 5).andExpect(status().isOk())
                .andExpect(jsonPath("$.available").value(true))
                .andExpect(jsonPath("$.totalAtp").value(12))
                .andExpect(jsonPath("$.options[0].centerId").value(MADRID))
                .andExpect(jsonPath("$.options[0].fulfillmentType").value("SHIP_FROM_STORE"));
        query("A", 9).andExpect(jsonPath("$.available").value(false)); // no single center has nine
        query("NOPE", 1).andExpect(status().isNotFound());
        query("A", 0).andExpect(status().isBadRequest());
    }

    @Test
    void followsOutboxEventsDeliveredThroughKafka() {
        stock("A", MADRID, 4);
        reserve("o", "A", 3);
        // Stands in for Debezium, which copies the payload column to oms.stock.events.
        jdbc.sql("SELECT aggregate_id, payload::text FROM outbox_events WHERE aggregate_type = 'stock'")
                .query((rs, n) -> kafka.send("oms.stock.events", rs.getString(1), rs.getString(2))).list();
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                query("A", 1).andExpect(status().isOk()).andExpect(jsonPath("$.totalAtp").value(1)));
    }

    @Test
    void anOlderVersionNeverOverwritesANewerOne() throws Exception {
        stock("A", MADRID, 1);
        var sku = new Sku("A");
        var center = new CenterId(MADRID);
        projection.project(new AtpEntry(sku, center, 7, 10, Instant.now()));
        projection.project(new AtpEntry(sku, center, 99, 9, Instant.now()));
        query("A", 1).andExpect(jsonPath("$.totalAtp").value(7));
    }

    @Test
    void aRedisOutageDegradesReadsButNotReservations() throws Exception {
        stock("A", MADRID, 4);
        var docker = DockerClientFactory.instance().client();
        docker.pauseContainerCmd(redisContainer.getContainerId()).exec();
        try {
            query("A", 1).andExpect(status().isServiceUnavailable());
            assertThat(reserve("o", "A", 1).lines()).hasSize(1);
        } finally {
            docker.unpauseContainerCmd(redisContainer.getContainerId()).exec();
        }
    }
}
