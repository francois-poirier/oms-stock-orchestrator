package com.retail.oms.it;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class KafkaOutageIT extends IntegrationTest {
    @Autowired
    private KafkaContainer broker;
    @Autowired
    private KafkaTemplate<Object, Object> kafka;

    @Test
    void reservationsContinueWhileKafkaIsDownAndConsumersRecover() throws Exception {
        stock("A", MADRID, 5);

        Faults.whileFrozen(broker, () -> {
            var group = reserve("kafka-down", "A", 1);
            assertThat(statusOf(group)).isEqualTo("SOFT");
            assertThat(events("StockReserved")).isEqualTo(1);
            mvc.perform(get("/actuator/health/readiness")).andExpect(status().isOk());
        });

        var group = reserve("kafka-back", "A", 1);
        kafka.send("payments.events", "kafka-back", ("{\"eventId\":\"%s\",\"eventType\":\"PaymentConfirmed\","
                + "\"eventVersion\":1,\"payload\":{\"orderId\":\"kafka-back\"}}").formatted(UUID.randomUUID())).join();
        await().atMost(Duration.ofSeconds(60)).until(() -> statusOf(group).equals("HARD"));
    }
}
