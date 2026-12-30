package com.retail.oms.bootstrap;

import com.retail.oms.application.port.out.*;
import com.retail.oms.application.service.AvailabilityService;
import com.retail.oms.application.service.CreateReservationService;
import com.retail.oms.application.service.InventoryService;
import com.retail.oms.application.service.LatePaymentService;
import com.retail.oms.application.service.ReservationLifecycleService;
import com.retail.oms.application.service.ReservationSettings;
import com.retail.oms.application.service.RetentionService;
import com.retail.oms.application.service.ShipmentService;
import com.retail.oms.application.service.ShortPickService;
import com.retail.oms.infrastructure.sourcing.SourcingProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Assembles the framework-free use cases from the available adapters. */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties({ReservationProperties.class, SourcingProperties.class,
        RetentionProperties.class})
class UseCaseConfiguration {

    @Bean
    ReservationSettings reservationSettings(ReservationProperties properties) {
        return properties.toSettings();
    }

    @Bean
    CreateReservationService createReservationService(TransactionPort transactions, ReservationRepositoryPort reservations,
                                                      InventoryPort inventory, OutboxPort outbox,
                                                      IdempotencyPort idempotency, SourcingPort sourcing, ClockPort clock,
                                                      MetricsPort metrics, ReservationSettings settings) {
        return new CreateReservationService(transactions, reservations, inventory, outbox, idempotency, sourcing, clock,
                metrics, settings);
    }

    @Bean
    ReservationLifecycleService reservationLifecycleService(TransactionPort transactions,
                                                            ReservationRepositoryPort reservations,
                                                            InventoryPort inventory, OutboxPort outbox,
                                                            ProcessedEventPort processedEvents,
                                                            IdempotencyPort idempotency, ClockPort clock,
                                                            MetricsPort metrics, ReservationSettings settings,
                                                            LatePaymentService latePayments) {
        return new ReservationLifecycleService(transactions, reservations, inventory, outbox, processedEvents,
                idempotency, clock, metrics, settings, latePayments);
    }

    @Bean
    LatePaymentService latePaymentService(TransactionPort transactions, ReservationRepositoryPort reservations,
                                          InventoryPort inventory, OutboxPort outbox,
                                          LatePaymentSagaRepositoryPort sagas, SourcingPort sourcing,
                                          CenterDirectoryPort centers, ClockPort clock, MetricsPort metrics,
                                          ReservationSettings settings) {
        return new LatePaymentService(transactions, reservations, inventory, outbox, sagas, sourcing, centers, clock,
                metrics, settings);
    }

    @Bean
    ShipmentService shipmentService(TransactionPort transactions, ReservationRepositoryPort reservations,
                                    InventoryPort inventory, OutboxPort outbox, ProcessedEventPort processedEvents,
                                    ClockPort clock) {
        return new ShipmentService(transactions, reservations, inventory, outbox, processedEvents, clock);
    }

    @Bean
    ShortPickService shortPickService(TransactionPort transactions, ReservationRepositoryPort reservations,
                                      InventoryPort inventory, OutboxPort outbox, ProcessedEventPort processedEvents,
                                      SagaRepositoryPort sagas, SourcingPort sourcing, ClockPort clock,
                                      MetricsPort metrics, ReservationSettings settings) {
        return new ShortPickService(transactions, reservations, inventory, outbox, processedEvents, sagas, sourcing,
                clock, metrics, settings);
    }

    @Bean
    InventoryService inventoryService(TransactionPort transactions, InventoryPort inventory, OutboxPort outbox,
                                      ProcessedEventPort processedEvents) {
        return new InventoryService(transactions, inventory, outbox, processedEvents);
    }

    @Bean
    RetentionService retentionService(RetentionPort records, RetentionProperties properties) {
        return new RetentionService(records, properties.outbox(), properties.processedEvents(), properties.batchSize());
    }

    @Bean
    AvailabilityService availabilityService(AvailabilityProjectionPort projection, CenterDirectoryPort centers,
                                            InventoryPort inventory) {
        return new AvailabilityService(projection, centers, inventory);
    }
}
