package com.retail.oms.infrastructure.messaging;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin.NewTopics;

import org.apache.kafka.clients.admin.NewTopic;

import java.util.stream.Stream;

/** Creates topics for development and tests. Production topics are provisioned by the platform. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnBooleanProperty("oms.kafka.create-topics")
class KafkaTopicsConfiguration {

    @Bean
    NewTopics omsTopics(@Value("${oms.kafka.topics.payments}") String payments,
                        @Value("${oms.kafka.topics.fulfillment}") String fulfillment,
                        @Value("${oms.kafka.topics.inventory-source}") String inventorySource,
                        @Value("${oms.kafka.topics.stock}") String stock) {
        return new NewTopics(Stream.of(payments, fulfillment, inventorySource, stock)
                .map(name -> TopicBuilder.name(name).partitions(3).replicas(1).build()).toArray(NewTopic[]::new));
    }
}
