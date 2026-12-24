**English** · [Español](../es/arquitectura.md) · [Français](../fr/architecture.md)

# Architecture — OMS Stock & Reservation Orchestrator

This document explains the structure of the system and why it is built this way. The behaviour it must satisfy is in the
[functional specification](functional-specification.md); the detailed rules are in the [technical specification](technical-specification.md).

## 1. Architecture decision records

### ADR-1 Hexagonal architecture, enforced by tests

- **Structure:** `oms-domain`, `oms-application`, `oms-infrastructure`, `oms-bootstrap`, with dependencies pointing inward.
- **Why:** the invariants (ATP, state transitions, saga decisions) stay pure Java. They are unit-tested without Spring,
  and the framework can change without touching them.
- **Enforcement:** `HexagonalArchitectureTest` (ArchUnit) runs in every build. A rule that inspects no classes fails too.

### ADR-2 Java 25 and virtual threads

- **Why:** checkout spikes produce many blocking calls (PostgreSQL, Redis, sourcing). Virtual threads avoid platform-thread
  exhaustion without reactive programming across transactional code.
- **Limit:** virtual threads add no database or downstream capacity. Pools, timeouts and bulkheads stay explicit.

### ADR-3 Spring Boot 4.2 starters and JSpecify null-safety

- **Why:** focused starters keep the classpath small. JSpecify `@NullMarked` packages, checked by NullAway at compile time,
  make nullness part of the contract between layers.

### ADR-4 Conditional SQL instead of distributed locks

- **Why:** a stock invariant is a single `UPDATE ... WHERE available >= quantity`. The database serializes the competing
  writers on the row, and there is no lock service to fail or to become a hot spot.
- **Consequence:** the state of the stock row is the only authority. Redis and Kafka never decide an allocation.

### ADR-5 Transactional outbox with Debezium CDC

- **Why:** writing to the database and publishing to Kafka in two steps can lose or invent events (the dual-write problem).
  Events are written in the business transaction and published from the transaction log.
- **Guard:** the outbox port is `MANDATORY`-transactional, and an ArchUnit rule forbids direct Kafka producers.

### ADR-6 Plain JDBC instead of JPA

- **Why:** the design relies on conditional statements, `RETURNING` clauses and `FOR UPDATE` ordering. Those are clearer and
  more predictable in SQL than through an object mapper that hides them.
- **Trade-off:** mapping code is written by hand. It is covered by the integration tests.

### ADR-7 Transitions as code, not a state-machine framework

- **Why:** the state model has seven states and a fixed transition table. A `switch` in `ReservationStatus` is tested
  exhaustively and needs no framework.
- **Rejected:** Spring State Machine, which the earlier design proposed, adds persistence and configuration for no benefit here.

### ADR-8 Non-blocking retries and dead-letter topics

- **Why:** a failing event must not block its partition. Retries move to retry topics with backoff; exhausted or invalid
  events go to a dead-letter topic with their exception recorded.

### ADR-9 Sagas for work that spans transactions

- **Why:** a short pick, or a late payment, needs a remote sourcing call between its database writes. Holding a transaction
  across that call would hold row locks during network latency.
- **Shape:** each saga is a persisted row with explicit states. A redelivered event or a recovery job resumes it.

### ADR-10 Separate the availability projection from the authority

- **Why:** availability is read far more often than it is written. A versioned Redis hash per SKU answers queries in one
  round trip, and it can be discarded and rebuilt from the database.
- **Rule:** a projection entry is written only if its version is not older than the stored one.

## 2. Context view (C1)

![Context](../C1_Context.svg)

```mermaid
flowchart TB
    Customer["Customer<br/>(web or app)"]
    Associate["Store associate<br/>(PDA, POS)"]
    Gateway["API gateway / BFF"]
    OMS["OMS Stock & Reservation Orchestrator"]
    ERP["ERP / SAP<br/>master physical stock"]
    Payments["Payment gateway"]
    WMS["WMS and store systems<br/>picking, shipments"]

    Customer -->|availability, checkout| Gateway
    Associate -->|availability, picking| Gateway
    Gateway -->|REST| OMS
    Payments -->|PaymentConfirmed, PaymentRejected| OMS
    WMS -->|ShortPickReported, ShipmentConfirmed| OMS
    ERP -->|PhysicalStockUpdated, InventoryAdjusted| OMS
    OMS -->|events| WMS
```

The OMS does not integrate with SAP directly. Inventory events arrive on a topic that the ERP integration team owns.

## 3. Container view (C2)

![Containers](../C2_Containers.svg)

```mermaid
flowchart TB
    Gateway["API gateway"]
    Kafka[("Apache Kafka")]
    Sourcing["Sourcing engine"]
    Redis[("Redis<br/>ATP projection")]
    DB[("PostgreSQL<br/>stock, reservations, outbox, sagas")]
    Debezium["Debezium connector<br/>Kafka Connect"]

    subgraph OMS ["OMS application (one Spring Boot deployment)"]
        API["REST API<br/>reservations, availability"]
        Consumers["Event consumers<br/>payments, fulfillment, inventory"]
        Core["Use cases<br/>reservations, sagas, projection"]
        Jobs["Scheduled jobs<br/>ShedLock"]
    end

    Gateway --> API
    API --> Core
    Consumers --> Core
    Jobs --> Core
    Core -->|conditional SQL in short transactions| DB
    Core -->|HTTP with timeouts| Sourcing
    Core -->|versioned writes| Redis
    API -->|reads| Redis
    DB -->|WAL, committed outbox rows| Debezium
    Debezium --> Kafka
    Kafka --> Consumers
```

Two differences from the earlier design:

- There is no separate Kafka Streams application. The ATP projection is updated by a listener inside the OMS, from the
  `AtpChanged` events that the OMS itself writes. This keeps the projection's version logic in one place.
- Availability is served by the same deployment as the rest of the API. It was reactive (WebFlux) in the early design.
  See ADR-2 for why blocking I/O on virtual threads was chosen.

The legacy/SAP/WMS anti-corruption adapter from the first design is not part of this repository. The contracts for those
systems are defined in `contracts/` and must be implemented by the integration teams that own them.

## 4. Component view (C3)

```mermaid
flowchart TB
    subgraph Inbound ["Inbound adapters"]
        Rest["ReservationController<br/>AvailabilityController"]
        Listeners["Kafka listeners<br/>payments, fulfillment, inventory, ATP"]
        Scheduler["MaintenanceJobs"]
    end

    subgraph Core ["Application services"]
        Create["CreateReservationService"]
        Lifecycle["ReservationLifecycleService<br/>confirm, reject, cancel, expire, timeout"]
        Shipments["ShipmentService"]
        ShortPick["ShortPickService"]
        Late["LatePaymentService"]
        Inventory["InventoryService"]
        Availability["AvailabilityService"]
    end

    subgraph Outbound ["Outbound adapters"]
        Tx["TransactionAdapter"]
        Stock["JdbcInventoryAdapter<br/>conditional statements"]
        Repo["JdbcReservationRepository"]
        Sagas["JdbcSagaRepository<br/>JdbcLatePaymentSagaRepository"]
        Outbox["JdbcOutboxAdapter<br/>MANDATORY transaction"]
        Dedup["JdbcDeduplicationAdapter"]
        Sourcing["HttpSourcingAdapter<br/>LocalSourcingAdapter"]
        Proj["RedisAvailabilityProjection"]
    end

    Rest --> Create
    Rest --> Lifecycle
    Rest --> Availability
    Listeners --> Lifecycle
    Listeners --> Shipments
    Listeners --> ShortPick
    Listeners --> Inventory
    Listeners --> Availability
    Scheduler --> Lifecycle
    Scheduler --> ShortPick
    Scheduler --> Late
    Scheduler --> Availability
    Lifecycle --> Late
    Create --> Sourcing
    ShortPick --> Sourcing
    Late --> Sourcing
    Create --> Stock
    Lifecycle --> Repo
    Create --> Outbox
    Lifecycle --> Outbox
    Shipments --> Stock
    Inventory --> Stock
    Availability --> Proj
    Create -.-> Tx
    Lifecycle -.-> Tx
```

Every service receives its outbound ports through its constructor. Nothing in this diagram depends on a service class in the
infrastructure layer (enforced by ArchUnit).

## 5. Code view (C4 level 4)

```mermaid
classDiagram
    class Reservation {
        +ReservationId id
        +ReservationGroupId groupId
        +Sku sku
        +CenterId centerId
        +Quantity quantity
        +ReservationStatus status
        +Instant expiresAt
        +confirm(orderId, now) Reservation
        +expire(now) Reservation
        +shortPick(now) Reservation
        +replacementAt(center, now) Reservation
        +reservedAgainAt(center, orderId, now) Reservation
    }

    class ReservationStatus {
        <<enumeration>>
        SOFT
        HARD
        EXPIRED
        CANCELLED
        CANCELLED_SHORT_PICK
        FULFILLED
        ALLOCATION_TIMED_OUT
        +canTransitionTo(target) boolean
    }

    class FulfillmentSaga {
        +UUID id
        +State state
        +reassigned(center, now)
        +attemptFailed(error, max, now)
    }

    class LatePaymentSaga {
        +UUID id
        +State state
        +reserved(now)
        +attemptFailed(error, max, now)
    }

    class InventoryPort {
        <<interface>>
        +tryReserve(sku, center, qty) Optional
        +release(sku, center, qty) StockPosition
        +ship(sku, center, qty, sourceVersion) StockPosition
        +releaseToQuarantine(sku, center, reserved, missing, blockAtOrBelow) StockPosition
    }

    class CreateReservationService {
        +create(command) Result
    }

    class ShortPickService {
        +handle(command)
        +resumePending() int
    }

    class ReservationLifecycleService {
        +confirm(command) Outcome
        +reject(command)
        +cancel(command) ReservationGroup
        +expireBatch() BatchResult
        +timeOutStaleAllocations() BatchResult
    }

    class JdbcInventoryAdapter {
        +tryReserve(...)
    }

    Reservation --> ReservationStatus
    CreateReservationService ..> InventoryPort
    ShortPickService ..> FulfillmentSaga
    ReservationLifecycleService ..> Reservation
    JdbcInventoryAdapter ..|> InventoryPort
```

## 6. Quarantine decision

The short-pick quarantine is a policy, not a constant. The stock statement receives the threshold below which the whole
balance is blocked, and computes it in the same row update:

```text
sellable after = physical - reserved + failed_quantity - quarantined - safety_stock - missing_units
block the balance when sellable after <= blockAtOrBelow
```

`BLOCK_ALL` passes a value that always blocks, `MISSING_UNITS` one that never does, and `BY_REMAINING_STOCK` uses the
configured threshold (2). `QuarantineIT` checks each case against PostgreSQL.

## 7. Module dependency rules

| From | May depend on |
|---|---|
| `oms-domain` | Java standard library and JSpecify |
| `oms-application` | `oms-domain`, Java standard library, JSpecify |
| `oms-infrastructure` | `oms-application`, Spring, JDBC, Kafka, Redis, Resilience4j, Micrometer |
| `oms-bootstrap` | `oms-infrastructure` and everything it needs at runtime |

Packages inside `oms-infrastructure` never depend on one another (`persistence`, `redis`, `sourcing`, `messaging`, `web`,
`scheduling`, `observability`), except through shared utilities in the same adapter.

## 8. Diagram sources

- The Structurizr model in [`docs/oms-stock-orchestrator.dsl`](../oms-stock-orchestrator.dsl) and the SVG exports in `docs/`
  describe the **first** design (Kafka Streams, WebFlux, Oracle, Spanish labels). They are kept for reference and should be
  regenerated from the model in this document before they are used for review.
- The Mermaid diagrams on this page describe the current implementation.
