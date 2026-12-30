package com.retail.oms.infrastructure.messaging;

import com.retail.oms.domain.exception.DomainException;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.SameIntervalTopicReuseStrategy;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/** Retries transient failures on retry topics; business and format failures go directly to the dead-letter topic. */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@RetryableTopic(
        attempts = "${oms.kafka.retry.attempts}",
        backOff = @BackOff(delayString = "${oms.kafka.retry.delay-ms}", multiplier = 2,
                maxDelayString = "${oms.kafka.retry.max-delay-ms}", jitterString = "${oms.kafka.retry.jitter-ms}"),
        // Names must not contain the delay: jitter would change them on every start and strand pending retries.
        topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
        // One topic per attempt. Sharing a topic between equal delays makes the topics depend on the random jitter once
        // the maximum delay is reached, and startup fails for some of the outcomes.
        sameIntervalTopicReuseStrategy = SameIntervalTopicReuseStrategy.MULTIPLE_TOPICS,
        autoCreateTopics = "${oms.kafka.create-topics}",
        exclude = {DomainException.class, InvalidEventException.class},
        traversingCauses = "true")
@interface NonBlockingRetry {
}
