package com.retail.oms.it;

import com.retail.oms.application.port.in.PurgeExpiredRecordsUseCase;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** The outbox through a real Debezium connector, configured as in deploy/debezium. */
class CdcOutageIT extends IntegrationTest {
    private static final String CONNECTOR = "oms-outbox";
    private static final Duration PATIENCE = Duration.ofSeconds(90);

    @Autowired
    private Network network;
    @Autowired
    private PostgreSQLContainer database;
    @Autowired
    private KafkaContainer broker;
    @Autowired
    private JsonMapper json;
    @Autowired
    private PurgeExpiredRecordsUseCase retention;

    private final HttpClient http = HttpClient.newHttpClient();
    private String connectUrl = "";

    @Test
    void eventsWrittenAndPurgedWhileTheConnectorIsPausedAreStillPublished() throws Exception {
        try (var connect = new GenericContainer<>("quay.io/debezium/connect:3.3")
                .withNetwork(network)
                .withEnv(Map.of("BOOTSTRAP_SERVERS", "kafka:19092", "GROUP_ID", "oms-connect",
                        "CONFIG_STORAGE_TOPIC", "connect-configs", "OFFSET_STORAGE_TOPIC", "connect-offsets",
                        "STATUS_STORAGE_TOPIC", "connect-status"))
                .withExposedPorts(8083)
                .waitingFor(Wait.forHttp("/connectors").forPort(8083).withStartupTimeout(Duration.ofMinutes(3)))) {
            connect.start();
            connectUrl = "http://" + connect.getHost() + ":" + connect.getMappedPort(8083) + "/connectors";
            try {
                register();
                stock("A", MADRID, 10);
                reserve("cdc-before", "A", 1);
                awaitPublished(eventIds());

                send("PUT", "/" + CONNECTOR + "/pause", null);
                awaitState("PAUSED");
                jdbc.sql("DELETE FROM outbox_events").update();
                reserve("cdc-paused", "A", 1);
                Set<String> missed = eventIds();
                jdbc.sql("UPDATE outbox_events SET created_at = now() - interval '8 days'").update();
                assertThat(retention.purgeOutbox().deleted()).isEqualTo(missed.size());
                assertThat(published()).doesNotContainAnyElementsOf(missed);

                send("PUT", "/" + CONNECTOR + "/resume", null);
                awaitPublished(missed);
            } finally {
                send("DELETE", "/" + CONNECTOR, null);
                await().atMost(PATIENCE).ignoreExceptions().until(() -> count("""
                        SELECT count(pg_drop_replication_slot(slot_name)) FROM pg_replication_slots
                        WHERE slot_name = 'oms_outbox'""") >= 0);
                jdbc.sql("DROP PUBLICATION IF EXISTS oms_outbox").update();
            }
        }
    }

    private void register() throws IOException, InterruptedException {
        var connector = (ObjectNode) json.readTree(
                Files.readString(Path.of("../deploy/debezium/outbox-connector.json")));
        var config = (ObjectNode) connector.get("config");
        config.put("database.user", database.getUsername());
        config.put("database.password", database.getPassword());
        config.put("database.dbname", database.getDatabaseName());
        send("POST", "", json.writeValueAsString(connector));
        awaitState("RUNNING");
    }

    private void awaitState(String state) {
        await().atMost(PATIENCE).pollInterval(Duration.ofMillis(500)).until(() -> {
            var status = json.readTree(send("GET", "/" + CONNECTOR + "/status", null));
            var tasks = status.path("tasks");
            return tasks.size() == 1 && tasks.get(0).path("state").asString("").equals(state);
        });
    }

    private String send(String method, String path, String body) throws IOException, InterruptedException {
        var request = HttpRequest.newBuilder(URI.create(connectUrl + path)).header("Content-Type", "application/json")
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(body))
                .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString()).body();
    }

    private Set<String> eventIds() {
        return new HashSet<>(jdbc.sql("SELECT event_id::text FROM outbox_events").query(String.class).list());
    }

    private void awaitPublished(Set<String> ids) {
        assertThat(ids).isNotEmpty();
        await().atMost(PATIENCE).untilAsserted(() -> assertThat(published()).containsAll(ids));
    }

    /** The event ids found on the topics the connector routes to. */
    private Set<String> published() {
        Map<String, Object> config = Map.of("bootstrap.servers", broker.getBootstrapServers(),
                "group.id", UUID.randomUUID().toString());
        var ids = new HashSet<String>();
        try (var consumer = new DefaultKafkaConsumerFactory<>(config, new StringDeserializer(), new StringDeserializer())
                .createConsumer()) {
            var topics = consumer.listTopics();
            var partitions = List.of("oms.reservation.events", "oms.stock.events").stream()
                    .flatMap(t -> topics.getOrDefault(t, List.of()).stream())
                    .map(p -> new TopicPartition(p.topic(), p.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            var end = consumer.endOffsets(partitions);
            while (partitions.stream().anyMatch(p -> consumer.position(p) < end.get(p))) {
                consumer.poll(Duration.ofMillis(200))
                        .forEach(r -> ids.add(json.readTree(r.value()).path("eventId").asString("")));
            }
        }
        return ids;
    }
}
