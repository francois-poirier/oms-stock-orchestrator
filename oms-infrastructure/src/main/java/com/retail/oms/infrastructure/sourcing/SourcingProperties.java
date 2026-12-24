package com.retail.oms.infrastructure.sourcing;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.net.URI;
import java.time.Duration;

/** @param mode LOCAL ranks centers from the OMS database; HTTP asks the Sourcing Engine */
@ConfigurationProperties("oms.sourcing")
public record SourcingProperties(@DefaultValue("LOCAL") Mode mode,
                                 @DefaultValue("http://localhost:8090") URI baseUrl,
                                 @DefaultValue("500ms") Duration connectTimeout,
                                 @DefaultValue("2s") Duration readTimeout,
                                 @DefaultValue("50") int maxConcurrentCalls,
                                 @DefaultValue("50") float failureRateThreshold,
                                 @DefaultValue("20") int slidingWindow,
                                 @DefaultValue("10s") Duration openDuration) {
    public enum Mode {
        LOCAL, HTTP
    }
}
