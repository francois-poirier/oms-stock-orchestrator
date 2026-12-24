package com.retail.oms.infrastructure.sourcing;

import au.com.dius.pact.consumer.MockServer;
import au.com.dius.pact.consumer.dsl.PactBuilder;
import au.com.dius.pact.consumer.dsl.PactDslJsonRootValue;
import au.com.dius.pact.consumer.junit5.PactConsumerTestExt;
import au.com.dius.pact.consumer.junit5.PactTestFor;
import au.com.dius.pact.core.model.PactSpecVersion;
import au.com.dius.pact.core.model.V4Pact;
import au.com.dius.pact.core.model.annotations.Pact;
import au.com.dius.pact.core.model.annotations.PactDirectory;
import com.retail.oms.application.port.out.SourcingPort;
import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.Destination;
import com.retail.oms.domain.model.Quantity;
import com.retail.oms.domain.model.Sku;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.web.client.RestClient;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static au.com.dius.pact.consumer.dsl.LambdaDsl.newJsonBody;
import static org.assertj.core.api.Assertions.assertThat;

/** Records what the OMS needs from the Sourcing Engine. The provider verifies the generated pact in its own build. */
@ExtendWith(PactConsumerTestExt.class)
@PactTestFor(providerName = "sourcing-engine", pactVersion = PactSpecVersion.V4)
@PactDirectory("../contracts/pacts")
class SourcingEnginePactTest {

    @Pact(consumer = "oms-stock-orchestrator")
    V4Pact ranksCandidates(PactBuilder builder) {
        return builder.usingLegacyDsl()
                .given("MADRID-01 and ALMACEN-CENTRAL can fulfill two units of SKU-001")
                .uponReceiving("a request for ranked centers that excludes a failed center")
                .method("POST").path("/api/v1/sourcing/candidates")
                .headers(Map.of("Content-Type", "application/json", "X-Correlation-Id", "corr-1"))
                .body(newJsonBody(b -> b
                        .minArrayLike("items", 1, i -> i.stringType("sku", "SKU-001").integerType("quantity", 2))
                        .stringType("country", "ES").stringType("postalCode", "28001")
                        .minArrayLike("excludedCenterIds", 0,
                                PactDslJsonRootValue.stringType("BARCELONA-02"), 1)
                        .stringType("orderId", "order-456")).build())
                .willRespondWith().status(200).headers(Map.of("Content-Type", "application/json"))
                .body(newJsonBody(b -> b.minArrayLike("candidates", 1, c -> c.stringType("centerId", "MADRID-01")))
                        .build())
                .toPact(V4Pact.class);
    }

    @Test
    void understandsTheAnswer(MockServer server) {
        var properties = new SourcingProperties(SourcingProperties.Mode.HTTP, URI.create(server.getUrl()),
                Duration.ofSeconds(1), Duration.ofSeconds(5), 5, 50, 4, Duration.ofMinutes(1));
        var adapter = new HttpSourcingAdapter(RestClient.builder(), properties, new SimpleMeterRegistry());
        assertThat(adapter.rankCandidates(new SourcingPort.Request(
                List.of(new SourcingPort.Line(new Sku("SKU-001"), new Quantity(2))), new Destination("ES", "28001"),
                Set.of(new CenterId("BARCELONA-02")), "order-456", "corr-1"))).containsExactly(new CenterId("MADRID-01"));
    }
}
