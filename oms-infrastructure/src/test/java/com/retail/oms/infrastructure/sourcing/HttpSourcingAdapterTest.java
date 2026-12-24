package com.retail.oms.infrastructure.sourcing;

import com.retail.oms.application.exception.SourcingUnavailableException;
import com.retail.oms.application.port.out.SourcingPort;
import com.retail.oms.domain.model.CenterId;
import com.retail.oms.domain.model.Destination;
import com.retail.oms.domain.model.Quantity;
import com.retail.oms.domain.model.Sku;
import com.sun.net.httpserver.HttpServer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.web.client.RestClient;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HttpSourcingAdapterTest {
    private final AtomicInteger calls = new AtomicInteger();
    private final AtomicReference<String> received = new AtomicReference<>();
    private final AtomicReference<String> correlation = new AtomicReference<>();
    private volatile int status = 200;
    private volatile long delayMillis;
    private HttpServer server;
    private HttpSourcingAdapter adapter;

    @BeforeEach
    void start() throws Exception {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/api/v1/sourcing/candidates", exchange -> {
            calls.incrementAndGet();
            received.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            correlation.set(exchange.getRequestHeaders().getFirst("X-Correlation-Id"));
            try {
                Thread.sleep(delayMillis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            byte[] body = "{\"candidates\":[{\"centerId\":\"A\"},{\"centerId\":\"B\"}]}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        var properties = new SourcingProperties(SourcingProperties.Mode.HTTP,
                URI.create("http://" + server.getAddress().getHostString() + ":" + server.getAddress().getPort()),
                Duration.ofMillis(500), Duration.ofMillis(300), 5, 50, 4, Duration.ofMinutes(1));
        adapter = new HttpSourcingAdapter(RestClient.builder(), properties, new SimpleMeterRegistry());
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    private List<CenterId> rank() {
        return adapter.rankCandidates(new SourcingPort.Request(
                List.of(new SourcingPort.Line(new Sku("S"), new Quantity(2))), new Destination("ES", "28001"),
                Set.of(new CenterId("BAD")), "order-1", "corr-1"));
    }

    @Test
    void keepsTheRankingAndSendsExclusionsAndCorrelation() {
        assertThat(rank()).containsExactly(new CenterId("A"), new CenterId("B"));
        assertThat(received.get()).contains("\"excludedCenterIds\":[\"BAD\"]", "\"quantity\":2");
        assertThat(correlation.get()).isEqualTo("corr-1");
    }

    @Test
    void timesOut() {
        delayMillis = 2_000;
        long start = System.nanoTime();
        assertThatThrownBy(this::rank).isInstanceOf(SourcingUnavailableException.class);
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofMillis(1_500));
    }

    @Test
    void stopsCallingAFailingEngine() {
        status = 500;
        for (int i = 0; i < 10; i++) {
            assertThatThrownBy(this::rank).isInstanceOf(SourcingUnavailableException.class);
        }
        assertThat(calls).hasValue(4);
    }
}
