package com.retail.oms.it;

import com.retail.oms.application.port.out.SourcingPort;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

@TestConfiguration(proxyBeanMethods = false)
class ContainersConfiguration {

    /** Lets containers added by a test, such as Debezium, reach the database and the broker. */
    @Bean
    Network network() {
        return Network.newNetwork();
    }

    @Bean
    @ServiceConnection
    PostgreSQLContainer postgres(Network network) {
        return new PostgreSQLContainer("postgres:17").withNetwork(network).withNetworkAliases("postgres")
                .withCommand("postgres", "-c", "wal_level=logical", "-c", "fsync=off");
    }

    @Bean
    @ServiceConnection
    KafkaContainer kafka(Network network) {
        return new KafkaContainer("apache/kafka:4.1.1").withNetwork(network).withListener("kafka:19092")
                // Tests write records dated in the past, which time-based retention would delete at any moment.
                .withEnv("KAFKA_LOG_RETENTION_MS", "-1");
    }

    @Bean
    @ServiceConnection(name = "redis")
    GenericContainer<?> redis() {
        return new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);
    }

    /** Lets a test make the real sourcing adapter fail for a number of calls. */
    @Bean
    static BeanPostProcessor sourcingFaults() {
        return new BeanPostProcessor() {
            @Override
            public Object postProcessAfterInitialization(Object bean, String name) {
                return bean instanceof SourcingPort port ? new FaultySourcing(port) : bean;
            }
        };
    }
}
