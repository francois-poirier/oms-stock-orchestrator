**English** · [Español](../es/guia-implementacion.md) · [Français](../fr/guide-implementation.md)

# Implementation guide

How the [functional](functional-specification.md) and [technical](technical-specification.md) specifications were built,
step by step. Each step can be tested before the next one starts.

## Commands

```bash
mvn test      # unit tests, ArchUnit, contract tests, nullness checks; no Docker needed
mvn verify    # also the integration tests, which start PostgreSQL, Kafka and Redis with Testcontainers
```

Integration tests need a Docker daemon. The first `mvn verify` downloads the container images.

## Build steps

| # | Step | Where | Checked by |
|---|---|---|---|
| 1 | Reservation state machine, ATP rule, saga states, events. Pure Java, immutable. | `oms-domain` | `ReservationTest` |
| 2 | Use cases and ports. Transactions are a port, so the layer has no framework. | `oms-application` | `ReservationUseCasesTest` with in-memory adapters that roll back |
| 3 | Schema, from migrations V1 to V4. | `oms-bootstrap/.../db/migration` | every integration test |
| 4 | PostgreSQL adapters: conditional stock statements, outbox, deduplication, sagas. | `infrastructure.persistence` | `ConcurrencyIT`, `QuarantineIT` |
| 5 | Sourcing: `local` (SQL ranking) or `http` (timeouts, bulkhead, circuit breaker). | `infrastructure.sourcing` | `HttpSourcingAdapterTest`, `SourcingEnginePactTest` |
| 6 | REST API, problem details, JWT scopes, correlation IDs. | `infrastructure.web` | `ReservationApiIT` |
| 7 | Kafka consumers with retry topics and dead letters. | `infrastructure.messaging` | `IncomingEventTest`, `ConsumedEventContractTest`, `EventFlowIT` |
| 8 | Redis projection with versioned writes and rebuild. | `infrastructure.redis` | `AvailabilityIT` |
| 9 | Expiry, timeout, saga recovery and projection jobs under ShedLock. | `infrastructure.scheduling` | `MaintenanceJobsIT` |
| 10 | Architecture rules. | `HexagonalArchitectureTest` | `mvn test` |
| 11 | Debezium outbox connector. | `deploy/debezium` | manual run, see below |
| 12 | Shipments and the allocation timeout. | `ShipmentService`, `ReservationLifecycleService` | `ReservationUseCasesTest.Shipping`, `EventFlowIT`, `MaintenanceJobsIT` |
| 13 | Late-payment recovery. | `LatePaymentService` | `ReservationUseCasesTest.PayingLate`, `ConcurrencyIT` |
| 14 | Contracts: JSON Schemas, AsyncAPI, Pact. | `contracts` | `PublishedEventContractTest`, `ConsumedEventContractTest`, `SourcingEnginePactTest` |

## Acceptance criteria

| Criterion | Tests |
|---|---|
| AC-01 Concurrency | `ConcurrencyIT.onlyOneBuyerGetsTheLastUnit`, `aHotSkuSellsExactlyItsStockAcrossCenters` |
| AC-02 Idempotency | `ConcurrencyIT.simultaneousRequestsWithOneKeyReserveOnce` |
| AC-03 Atomic publication | `ReservationApiIT.insufficientStockIsAProblemAndLeavesNothingBehind`, `EventFlowIT.theOutboxStoresACompleteEnvelope…` |
| AC-04 Expiration | `ConcurrencyIT.severalExpiryWorkersReleaseEachReservationOnce` |
| AC-05 Payment confirmation | `EventFlowIT.aRedeliveredPaymentConfirmsOnce`, `ConcurrencyIT.repeatedLatePaymentsReserveOnce` |
| AC-06 Short pick | `EventFlowIT.aShortPickSurvivesTransientSourcingFailuresThroughRetryTopics` |
| AC-07 Projection recovery | `AvailabilityIT.rebuildsALostProjectionAndRanksCentersByProximity` |
| AC-08 Shipment | `EventFlowIT.aShipmentAndItsStockUpdateDeductOnceInAnyOrder` |
| AC-09 Late payment | `ReservationUseCasesTest.PayingLate`, `ConcurrencyIT.paymentRacingExpirationHasOneWinner` |

After every integration test, `IntegrationTest` also checks that reserved stock equals the sum of active reservations.

## Decisions taken in this version

| Topic | Decision | Where it lives |
|---|---|---|
| Shipment | `ShipmentConfirmed` ends the hold and deducts stock once, guided by `sourceVersion`. | `ShipmentService`, `JdbcInventoryAdapter.ship` |
| Allocation TTL | 14 days. A HARD line without a shipment is released and escalated. | `oms.reservation.hard-allocation-ttl` |
| Late payment | Re-reserve for an expired checkout; escalate when stock is gone; never revive a cancelled checkout. | `LatePaymentService` |
| Short pick | `BY_REMAINING_STOCK`, threshold 2. Cycle count on every short pick. | `oms.reservation.quarantine-policy`, `quarantine-threshold` |
| Multi-line checkout | All or nothing, at one center. | `CreateReservationService` |
| Sourcing outages during recovery | Up to 10 attempts, then escalation. | `oms.reservation.max-resourcing-attempts` |

## Differences from the specification

- A reservation row holds one SKU line. Lines of a checkout share `group_id`, which the API calls `reservationId`.
  Events carry both `reservationId` and `lineId`. Reservation events are partitioned by `lineId`.
- `stock_reservations` stores the destination, because re-sourcing needs it.
- `AtpChanged` is an additional event. It carries the ATP and the row version used to order projection updates.
- `ShipmentConfirmed`, `ReservationFulfilled` and `CycleCountRequested` are additional events.
- Redis stores one hash per SKU, so an availability query needs one read and no key scan.
- Plain JDBC replaces JPA, because the design relies on conditional SQL.
- No Spring State Machine: the transitions are a `switch` in `ReservationStatus`.
- Table and enum names use `snake_case` (`inventory_stock`).
- The Sourcing Engine contract, the topic names and the payloads of consumed events are proposals in `contracts/`.

## Run it locally

The `local` profile disables authentication and creates topics. Never use it anywhere else.

```bash
docker compose up -d --wait
mvn package -DskipTests
java -jar oms-bootstrap/target/oms-bootstrap-1.0.0-SNAPSHOT.jar --spring.profiles.active=local
curl -X POST -H 'Content-Type: application/json' -d @deploy/debezium/outbox-connector.json localhost:8083/connectors
```

Add rows to `fulfillment_centers`, then send `PhysicalStockUpdated` events to `inventory.source.events`. `EventFlowIT`
contains an example of every consumed event.

Other environments need `DB_*`, `REDIS_*`, `KAFKA_BOOTSTRAP_SERVERS` and `OAUTH_JWK_SET_URI`. Set
`SPRING_SECURITY_OAUTH2_RESOURCESERVER_JWT_ISSUER_URI` as well; otherwise the token issuer is not verified.

## Verified end to end

On a local stack (PostgreSQL, Redis, Kafka and Debezium 3.3), a stock update, a reservation, a payment and a short pick
were run through the packaged application. The reservation was reassigned from MADRID-01 to CENTRAL, and availability
followed the changes through the projection. The shipment and late-payment flows are covered by the integration tests but
were not repeated in this manual run.

## Not implemented

- Partial allocation, split fulfillment and dead-letter replay tooling.
- Cleanup of the `outbox_events`, `processed_events` and `idempotency_keys` tables.
- Kubernetes manifests, the CI pipeline, OpenAPI documentation and load tests.
- Schema Registry and Pact Broker integration, and provider-side pact verification.
- Rate limiting and request-size limits, which are assumed to be in the API gateway.
- Failure injection for Kafka outages, CDC pauses, database failover and pod termination.
