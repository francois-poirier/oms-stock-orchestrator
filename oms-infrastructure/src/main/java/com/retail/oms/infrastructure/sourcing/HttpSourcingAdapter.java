package com.retail.oms.infrastructure.sourcing;

import com.retail.oms.application.exception.SourcingUnavailableException;
import com.retail.oms.application.port.out.SourcingPort;
import com.retail.oms.domain.model.CenterId;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.net.http.HttpClient;
import java.time.Duration;
import java.util.List;
import java.util.function.Supplier;

/** Calls the Sourcing Engine with timeouts, a bulkhead and a circuit breaker. It does not retry; callers decide. */
@Component
@ConditionalOnProperty(name = "oms.sourcing.mode", havingValue = "http")
class HttpSourcingAdapter implements SourcingPort {
    record SourcingRequest(List<Item> items, String country, String postalCode, List<String> excludedCenterIds,
                           @Nullable String orderId) {
        record Item(String sku, long quantity) {
        }
    }

    record SourcingResponse(@Nullable List<Candidate> candidates) {
        record Candidate(String centerId) {
        }
    }

    private final RestClient client;
    private final CircuitBreaker circuitBreaker;
    private final Bulkhead bulkhead;
    private final MeterRegistry metrics;

    HttpSourcingAdapter(RestClient.Builder builder, SourcingProperties properties, MeterRegistry metrics) {
        var factory = new JdkClientHttpRequestFactory(
                HttpClient.newBuilder().connectTimeout(properties.connectTimeout()).build());
        factory.setReadTimeout(properties.readTimeout());
        this.client = builder.baseUrl(properties.baseUrl()).requestFactory(factory).build();
        this.circuitBreaker = CircuitBreaker.of("sourcing", CircuitBreakerConfig.custom()
                .failureRateThreshold(properties.failureRateThreshold())
                .slidingWindowSize(properties.slidingWindow())
                .minimumNumberOfCalls(properties.slidingWindow())
                .waitDurationInOpenState(properties.openDuration()).build());
        this.bulkhead = Bulkhead.of("sourcing", BulkheadConfig.custom()
                .maxConcurrentCalls(properties.maxConcurrentCalls()).maxWaitDuration(Duration.ZERO).build());
        this.metrics = metrics;
    }

    @Override
    public List<CenterId> rankCandidates(Request request) {
        Supplier<List<CenterId>> call = Bulkhead.decorateSupplier(bulkhead,
                CircuitBreaker.decorateSupplier(circuitBreaker, () -> call(request)));
        var sample = Timer.start(metrics);
        String outcome = "error";
        try {
            List<CenterId> result = call.get();
            outcome = "success";
            return result;
        } catch (RuntimeException e) {
            throw new SourcingUnavailableException("the sourcing engine did not answer", e);
        } finally {
            sample.stop(metrics.timer("oms.sourcing.calls", "outcome", outcome));
        }
    }

    private List<CenterId> call(Request request) {
        var body = new SourcingRequest(
                request.lines().stream().map(l -> new SourcingRequest.Item(l.sku().value(), l.quantity().value())).toList(),
                request.destination().country(), request.destination().postalCode(),
                request.excludedCenters().stream().map(CenterId::value).sorted().toList(), request.orderId());
        var response = client.post().uri("/api/v1/sourcing/candidates")
                .contentType(MediaType.APPLICATION_JSON)
                .header("X-Correlation-Id", request.correlationId())
                .body(body).retrieve().body(SourcingResponse.class);
        if (response == null || response.candidates() == null) {
            throw new IllegalStateException("the sourcing engine returned no candidate list");
        }
        return response.candidates().stream().map(c -> new CenterId(c.centerId())).toList();
    }
}
