**English** · [Español](../es/especificacion-tecnica.md) · [Français](../fr/specification-technique.md)

# Technical Specification — OMS Stock & Reservation Orchestrator

| | |
|---|---|
| Version | 1.1 (aligned with the implementation) |
| Target platform | Java 25, Spring Boot 4.2, PostgreSQL, Kafka, Redis, Kubernetes |
| Companion documents | [Functional specification](functional-specification.md) · [Architecture](architecture.md) · [Implementation guide](implementation-guide.md) |

## 1. Architecture overview

The system is a hexagonal (ports and adapters) application split into four Maven modules. Dependencies point inward only:

```text
oms-domain  <-  oms-application  <-  oms-infrastructure  <-  oms-bootstrap
```

Domain and application code never import Spring, JPA, Kafka, Redis or HTTP types. These boundaries are enforced by
ArchUnit tests that fail the build (section 17.2).

The design combines:

- Short, conditional PostgreSQL transactions as the only authority for stock.
- A transactional outbox, published by Debezium CDC.
- Kafka with idempotent consumers, non-blocking retry topics and dead-letter topics.
- A versioned Redis projection for reads.
- Virtual threads for blocking I/O, bounded by pools and timeouts.

## 2. Modules

### 2.1 oms-domain

Pure Java 25 with JSpecify annotations only:

- `Reservation`, `ReservationGroup`, `ReservationStatus` (with the transition table), `StockPosition` (ATP rule).
- `Sku`, `CenterId`, `Quantity`, `Destination`, `FulfillmentCenter`, `ReservationId`, `ReservationGroupId`.
- `FulfillmentSaga` and `LatePaymentSaga`: state machines for the two multi-transaction recoveries.
- `QuarantinePolicy`, the domain events (`DomainEvent`), and the domain exceptions.

### 2.2 oms-application

- **Inbound ports (use cases):** `CreateReservationUseCase`, `GetReservationUseCase`, `CancelReservationUseCase`,
  `ConfirmReservationUseCase`, `RejectPaymentUseCase`, `ExpireReservationsUseCase`, `ConfirmShipmentUseCase`,
  `HandleShortPickUseCase`, `RecoverLatePaymentsUseCase`, `UpdateInventoryUseCase`, `QueryAvailabilityUseCase`,
  `ProjectAvailabilityUseCase`.
- **Outbound ports:** `TransactionPort`, `ClockPort` (database time), `ReservationRepositoryPort`, `InventoryPort`,
  `OutboxPort`, `ProcessedEventPort`, `IdempotencyPort`, `SourcingPort`, `SagaRepositoryPort`,
  `LatePaymentSagaRepositoryPort`, `AvailabilityProjectionPort`, `CenterDirectoryPort`, `MetricsPort`.
- **Services** implement the use cases. They contain no framework code, so they run in unit tests against in-memory
  adapters that roll back on failure.

### 2.3 oms-infrastructure

- `persistence`: JDBC repositories and the conditional stock statements, the outbox writer and the deduplication and
  saga tables. Plain JDBC (`JdbcClient`) is used instead of JPA (ADR-6).
- `sourcing`: `LocalSourcingAdapter` (ranks centers from the OMS database) and `HttpSourcingAdapter` (calls the Sourcing
  Engine with timeouts, a bulkhead and a circuit breaker).
- `redis`: the ATP projection.
- `web`: REST controllers, problem details, security configuration, correlation IDs.
- `messaging`: Kafka listeners, the retry and dead-letter annotation, and event parsing.
- `scheduling`: ShedLock-protected jobs.
- `observability`: Micrometer metrics.

### 2.4 oms-bootstrap

Spring Boot entry point, configuration properties, use-case wiring, `application.yml`, and the Flyway migrations. It holds
no business rules.

## 3. Concurrency model

### 3.1 Virtual threads

Virtual threads are enabled (`spring.threads.virtual.enabled=true`). They do not add capacity downstream, so every
resource has an explicit limit:

| Resource | Limit |
|---|---|
| JDBC pool | `DB_POOL_SIZE` (20 by default) |
| Database statements | 5 s query timeout; 10 s transaction timeout |
| Sourcing HTTP | 500 ms connect timeout, 2 s read timeout, 50 concurrent calls |
| Redis | 250 ms timeout |
| Kafka consumers | `KAFKA_CONCURRENCY` (3 by default) |

Thread-local state is not used for business data. The correlation ID travels in the MDC for logs and in explicit
parameters for events.

### 3.2 Atomic stock allocation

Distributed locks never protect normal allocation. Stock changes are single conditional statements:

```sql
-- reserve
UPDATE inventory_stock
SET reserved_qty = reserved_qty + :quantity, version = version + 1, updated_at = CURRENT_TIMESTAMP
WHERE sku = :sku AND center_id = :centerId
  AND quarantine = FALSE
  AND physical_qty - reserved_qty - quarantined_qty - safety_stock >= :quantity
RETURNING *;
```

Zero rows affected means insufficient or ineligible stock. Release, shipment and quarantine are guarded the same way
(`reserved_qty >= :quantity`). The reservation state transition is checked in the domain and persisted with a version
condition, so a line is released only from an active state.

### 3.3 Transaction boundaries

Each use case runs in short local transactions. Remote calls never run inside a transaction.

| Operation | Transaction contents |
|---|---|
| Create reservation | Check idempotency key → conditional allocation per line → insert lines → outbox events → store the result. Sourcing runs before, outside the transaction. A conflict at one center rolls back that center and tries the next. |
| Confirm payment | Register event ID → lock the checkout lines → SOFT → HARD → outbox. A duplicate event ID ends the work. |
| Expire | One transaction per checkout: lock → re-check status and deadline → release → outbox. |
| Short pick | Transaction A: register event, fail the line, quarantine, create the saga row, outbox. Sourcing (outside). Transaction B: lock the saga, reserve at the first working center, create the replacement, outbox. |
| Late payment | Start recovery (saga row) in the payment transaction. Each attempt: sourcing (outside) → reserve and write the new lines in one transaction. |
| Shipment | Register event → lock lines → FULFILLED → ship stock → outbox. |

### 3.4 Locking and isolation

- READ COMMITTED is used. All stock invariants are enforced by conditional writes and CHECK constraints.
- Checkout lines are locked with `SELECT ... FOR UPDATE`, always in the same SKU order, which prevents deadlocks between
  multi-line checkouts (tested in `ConcurrencyIT`).
- Changing the isolation level requires load and deadlock tests first.

## 4. Persistence

The schema is defined by the Flyway migrations in `oms-bootstrap/src/main/resources/db/migration`.

| Table | Purpose | Key constraints |
|---|---|---|
| `fulfillment_centers` | Centers, type, country, postal code, active flag. | Fulfillment type check. |
| `inventory_stock` | Physical, reserved, quarantined and safety quantities, quarantine flag, source version. | PK (`sku`, `center_id`); non-negative CHECKs. |
| `stock_reservations` | One row per SKU line: checkout group, order or cart, center, quantity, destination, status, expiration, original line. | Status check; SOFT requires expiration; HARD forbids it; quantity > 0; at most one replacement per line. |
| `outbox_events` | Complete event envelopes (JSONB). | PK `event_id`. |
| `processed_events` | Consumed event IDs. | PK `event_id`. |
| `idempotency_keys` | Idempotency keys with request hash and resulting resource. | PK key. |
| `fulfillment_sagas` | Short-pick recoveries. | PK = triggering event ID. |
| `late_payment_sagas` | Late-payment recoveries. | PK = payment event ID; one per checkout (unique group). |
| `shedlock` | Cluster locks for scheduled jobs. | PK name. |

Indexes support the expiry query (partial index on SOFT lines), the shipment and timeout query (partial index on HARD
lines), the pending-saga queries, and the lookups by order, group and SKU-center.

**Naming.** Tables and columns use `snake_case`. The original specification used unseparated names; they were replaced
during implementation.

## 5. Reservation state rules

```text
SOFT  -> HARD, EXPIRED, CANCELLED
HARD  -> FULFILLED, CANCELLED, CANCELLED_SHORT_PICK, ALLOCATION_TIMED_OUT
EXPIRED, CANCELLED, CANCELLED_SHORT_PICK, FULFILLED, ALLOCATION_TIMED_OUT -> (none)
```

The transition table is a `switch` in `ReservationStatus`. A replacement is always a new line
(`replacementAt`, `reservedAgainAt`); the failed line is never reused.

## 6. Expiration scheduler

| Setting | Default |
|---|---|
| Interval | 30 s (`oms.scheduling.expiry-interval`) |
| Batch size | 500 lines (`oms.reservation.expiry-batch-size`) |
| Lock | ShedLock, name `releaseExpiredSoftReservations`, lock at most 5 minutes, database clock |
| Clock | PostgreSQL `CURRENT_TIMESTAMP` (BR-012) |

Selection uses the index:

```sql
SELECT reservation_id, group_id FROM stock_reservations
WHERE status = 'SOFT' AND expires_at < CURRENT_TIMESTAMP
ORDER BY expires_at, reservation_id
LIMIT 500;
```

The status and the deadline are checked again under the row lock, because a payment can race with expiration. A batch
drains up to 20 consecutive full batches per run.

Other scheduled jobs:

| Job | Default interval | Lock |
|---|---|---|
| Release expired SOFT lines | 30 s | `releaseExpiredSoftReservations` |
| Time out unshipped HARD lines | 1 h | `timeOutStaleAllocations` |
| Resume pending short-pick and late-payment sagas | 1 min | `resumePendingSagas` |
| Rebuild the ATP projection from stock | 15 min | `rebuildAtpProjection` (30 min lock) |

## 7. Short pick and sagas

### 7.1 Short pick

1. Transaction A registers the event, marks the HARD line CANCELLED_SHORT_PICK, releases its reserved units and
   quarantines the missing units according to the policy (section 6.1 of the functional specification), inserts a
   `fulfillment_sagas` row in state RESOURCING, and writes `StockReleased`, `AtpChanged` and `CycleCountRequested`.
2. Sourcing is asked for candidates, excluding every center already failed for this SKU. The result is filtered again
   in the application, so an exclusion cannot be bypassed (BR-009).
3. Transaction B locks the saga, reserves at the first candidate that still has stock, inserts the replacement line,
   marks the saga REASSIGNED, and writes `OrderReassigned`. If no candidate works, the saga becomes FAILED and a
   `FulfillmentException` is written.
4. A sourcing outage increments the saga's attempt counter. The redelivered event, or the `resumePendingSagas` job, picks
   up the saga again. After `oms.reservation.max-resourcing-attempts` attempts, the saga fails and is escalated.

The saga ID is the ID of the triggering event, so a redelivery finds its own saga instead of starting another.

### 7.2 Late payment

1. A `PaymentConfirmed` for a checkout whose lines are all EXPIRED creates a `late_payment_sagas` row in RESERVING.
2. Each attempt reserves every line again: first at the original center, then at the centers suggested by sourcing.
   The reservation is a new HARD line linked to the expired one, and `OrderReadyForPicking` is written.
3. If no center has stock, the saga becomes FAILED and each line produces `FulfillmentException(LATE_PAYMENT_OOS)`.
4. A checkout that was cancelled is never revived; the payment produces `FulfillmentException(LATE_PAYMENT)` (BR-017).

### 7.3 Shipment

`ShipmentConfirmed` carries `sourceVersion`, the ledger version of the goods issue on the same sequence as the inventory
events for that SKU and center. The inventory statement:

- always reduces reserved stock by the shipped quantity;
- reduces physical stock only if the row's `source_version` is older than the shipment's version, so an inventory snapshot
  that already reflects the goods issue does not deduct again;
- moves `source_version` forward to the greater of the two values.

If the physical snapshot arrives after the shipment with a version that already includes the goods issue, it is applied
without another deduction. An outdated snapshot that arrives later is ignored (FR-INV-004).

## 8. Kafka design

### 8.1 Topics

| Topic | Direction | Partition key |
|---|---|---|
| `oms.reservation.events` | published | line ID |
| `oms.order.events` | published | order ID |
| `oms.stock.events` | published | `sku:centerId` |
| `payments.events` | consumed | order ID |
| `fulfillment.events` | consumed | order ID |
| `inventory.source.events` | consumed | `sku:centerId` |

Names are configurable (`oms.kafka.topics.*`). Production names follow the organization's convention and must be
confirmed by the owning teams.

### 8.2 Delivery semantics

Transport is at-least-once. Effects are exactly-once in the business sense because of:

- atomic database transactions;
- unique event IDs in `processed_events`;
- idempotent state transitions;
- deterministic partition keys;
- the transactional outbox.

The system does not claim end-to-end exactly-once delivery.

### 8.3 Retries and dead letters

`@NonBlockingRetry` wraps every listener:

- up to 7 attempts (`oms.kafka.retry.attempts`), exponential backoff from 1 s to 30 s with jitter, about a minute in total;
- each source topic therefore needs the retry topics `-retry-0` to `-retry-5` and `-dlt`;
- retry topics use suffixes with the index (`payments.events-retry-0`, …), so names do not change between restarts;
- `DomainException` and `InvalidEventException` are excluded from retries and go straight to the dead-letter topic
  (`payments.events-dlt`);
- a `@DltHandler` records the dead letter as a metric and a log entry, and the record stays on the topic for inspection.

Failures are classified:

- **Retriable:** timeouts, connection failures, transient database errors, unavailable dependencies.
- **Non-retriable:** malformed JSON, missing fields, unsupported `eventVersion`, impossible states.

Replaying dead letters is a manual, authorized operation. `{topic}` is the source topic, such as `payments.events`:

```text
GET  /actuator/deadletters                      # retained dead letters per source topic (oms:operate)
GET  /actuator/deadletters/{topic}?limit=20     # records, causes and payloads; also ?fromOffset= (oms:operate)
POST /actuator/deadletters/{topic}              # replay, at most 100 records (oms:replay)
     {"partition": 0, "offset": 12, "count": 1}
```

- A replay runs the listener of the source topic inside the service. Nothing is published to Kafka, so other consumers
  of a shared topic do not receive the event again.
- A batch is replayed in offset order and stops at the first failure. The record stays on the dead-letter topic.
- `PROCESSED` means that the listener raised no error, not that state changed: duplicates and stale inventory versions
  are ignored as on redelivery. An `InventoryAdjusted` older than the current source version therefore has no effect.
- Check that an old event still applies before replaying it: a `PaymentRejected` without a `reservationId` acts on the
  latest SOFT reservation of the order.
- Each replay is logged with the token subject and counted in `oms.events.dead_letter_replays`.
- A dead letter older than `oms.retention.processed-events` is refused, because an earlier replay may no longer be
  remembered.

### 8.4 Event envelope and versions

Envelope fields and payloads are defined in the functional specification (section 7.4) and in `contracts/events`.
`eventVersion` is 1. Within a version, changes are backward-compatible: fields may be added, never removed or retyped.

## 9. Outbox and CDC

Every business change writes its events to `outbox_events` in the same transaction. The `OutboxPort` implementation is
annotated `Propagation.MANDATORY`, so writing an event outside a transaction fails.

The Debezium PostgreSQL connector (`deploy/debezium/outbox-connector.json`) reads committed inserts with the `pgoutput`
plugin and routes them with the outbox event router:

- the route is the `aggregate_type` column (`reservation`, `order`, `stock`), giving `oms.<aggregate>.events`;
- the partition key is `aggregate_id`;
- the value is the stored envelope; updates and deletes are skipped.

CDC requirements from the original specification, and their status:

| Requirement | Status |
|---|---|
| Capture committed inserts only | Done (logical replication). |
| Preserve event IDs | Done. |
| Route by event type | Done (by aggregate type). |
| Preserve aggregate ordering | Done (partition key). |
| Monitor connector lag | Connector metrics must be wired in the platform. |
| Restart without loss | Done (replication slot offsets). |
| Clean up published rows | Not done; see open decisions. |

Consumers remain idempotent, since CDC and Kafka can both redeliver.

## 10. ATP projection (Redis)

### 10.1 Key design

One hash per SKU: `oms:atp:{sku}`, with one field per center. Each value is `version|atp|updatedAt`.

```text
HGET oms:atp:SKU-001 MADRID-01  ->  "12|4|2026-12-23T12:00:00Z"
```

A single `HGETALL` answers an availability query.

### 10.2 Projection rules

- A Lua script writes a value only if its version is greater than or equal to the stored version. Older updates are
  dropped (BR-015).
- The projection is written from `AtpChanged` events, which carry the authoritative ATP and the row version.
- The rebuild job recomputes every position from `inventory_stock` in pages of 1000. It never changes reservations.
- Entries have no expiration. The rebuild job and the version rules make expiration unnecessary.
- Redis is never an input to a reservation (FR-AVL-005).

### 10.3 Consistency and degradation

The availability API is eventually consistent. A stale positive answer can lead to a controlled 409 at reservation time,
never to overselling.

- Redis unavailable: availability returns 503; reservations continue through PostgreSQL (tested in `AvailabilityIT`).
- SKU known in PostgreSQL but absent from Redis: 503 with the message "temporarily unavailable", not "unknown" (FR-AVL-007).

## 11. Sourcing integration

The `SourcingPort` accepts lines (SKU and quantity), the destination, excluded centers, the order ID and the correlation
ID, and returns ranked candidate centers.

**Local adapter (default).** Ranks active centers in the destination country by postal-code proximity, then by the
smallest remaining stock of the requested lines.

**HTTP adapter.** Calls `POST /api/v1/sourcing/candidates` with a JSON body containing `items`, `country`, `postalCode`,
`excludedCenterIds`, `orderId`, and an `X-Correlation-Id` header. The response is `{"candidates": [{"centerId": "..."}]}`.

Technical requirements applied by the HTTP adapter:

- connect and read timeouts;
- a bulkhead (no waiting for a slot);
- a circuit breaker (opens at 50 % failures over 20 calls, stays open for 10 s);
- metrics by outcome (`oms.sourcing.calls`);
- no retries: callers decide, because the operation is not always safe to repeat.

The contract is checked by a Pact test (`contracts/pacts`). It is a proposal until the Sourcing Engine team verifies it.

## 12. REST adapter

- Spring Web MVC on virtual threads.
- Bean Validation at the boundary, mapped to `OMS_REQ_001`.
- RFC 9457 problem details with `code` and `correlationId` (section 7.3 of the functional specification).
- `Idempotency-Key` required on reservation creation and cancellation.
- `X-Correlation-Id` accepted from the caller when it matches `[A-Za-z0-9._-]{1,100}`, otherwise generated.
- Controllers call inbound ports only (enforced by ArchUnit).
- Request size and rate limits are enforced by the API gateway, not by the service.
- OpenAPI documentation is not yet published.

## 13. Security

- OAuth 2.0 resource server with JWT validation (`spring.security.oauth2.resourceserver`).
- Scopes: `reservations:write` (create), `reservations:cancel` (cancel), `oms:operate` (actuator endpoints), `oms:replay` (dead-letter replay).
- The `local` profile disables authentication. It must never run outside a developer machine.
- Kafka ACLs per producer and consumer, Redis authentication, and least-privilege database users are platform
  requirements, not configured by this application.
- Secrets come from environment variables that the platform injects from its secret store.

## 14. Observability

### 14.1 Metrics

| Metric | Type | Tags |
|---|---|---|
| `oms.reservations.attempts` | counter | `outcome` (created, replayed, out_of_stock, sourcing_unavailable) |
| `oms.allocation.conflicts` | counter | |
| `oms.reservations.expired` | counter | |
| `oms.reservations.expiry.backlog` | gauge | expired SOFT lines not yet released |
| `oms.reservations.expiry.oldest.seconds` | gauge | age of the oldest overdue SOFT line |
| `oms.reservations.allocation.timeouts` | counter | alert on any increase |
| `oms.payments.late` | counter | `outcome` (recovered, out_of_stock, unavailable, escalated) |
| `oms.resourcing` | counter | `outcome` (reassigned, no_alternative, unavailable) |
| `oms.sagas.pending` | gauge | pending short-pick and late-payment sagas |
| `oms.sourcing.calls` | timer | `outcome` |
| `oms.events.dead_letters` | counter | `topic` |

The original specification also asks for Kafka consumer lag, outbox-to-Kafka lag, Redis projection lag and database
pool utilization. These come from the platform's Kafka, Debezium and Hikari metrics and must be wired in dashboards.

### 14.2 Tracing and logging

OpenTelemetry (`spring-boot-starter-opentelemetry`) instruments HTTP, JDBC, Kafka and Redis. Logs are structured and carry
the correlation ID in the MDC. Personal data and payment data are not logged.

### 14.3 Alerts

Alert on: sustained outbox or CDC lag; consumer lag over threshold; growing expiry backlog; any dead letter; allocation
timeouts; pending sagas growing; sourcing failures; database pool exhaustion; Redis projection lag.

## 15. Resilience

| Failure | Behaviour |
|---|---|
| Redis unavailable | Reservations continue; availability returns 503. |
| Kafka unavailable | Business transactions commit to the outbox; publication resumes after recovery. |
| CDC unavailable | The outbox accumulates; alerts fire before retention limits. |
| Sourcing unavailable | New reservations fail fast with 503. Short picks and late payments keep their saga and retry. |
| PostgreSQL unavailable | Stock-changing operations fail. Reservations are never accepted optimistically. |
| Duplicated payment or WMS event | Idempotent no-op. |
| Pod terminated mid-event | The transaction rolls back; the event is redelivered and resumes its saga. |
| One pod fails | Other pods continue; ShedLock and Kafka rebalancing preserve processing. |

## 16. Performance and capacity

Targets to validate with load tests. First measurements, on a single developer machine, are in `load/README.md`:

| Target | Initial value |
|---|---|
| Availability read latency | p95 under 30 ms when Redis is healthy |
| Reservation latency | to be set after database and sourcing tests; track p50, p95 and p99 separately |
| Oversell | none, under the modeled maximum concurrency |
| Projection lag | p95 and maximum to be defined |
| Expired reservations | processed within the scheduler interval plus the backlog time |
| Recovery point | no committed reservation is lost |

Capacity models must include Black Friday concurrency, hot-SKU skew, connection limits, partition counts, Redis
throughput, outbox growth during outages, and dead-letter retention.

## 17. Testing strategy

### 17.1 Unit and contract tests

| Area | Tests |
|---|---|
| Domain | Transition table; quantity invariants; ATP rule; saga transitions; replacement and late-payment construction. |
| Application | All use cases against in-memory adapters: creation, fallback between centers, replays, late payments, short picks, shipments, timeouts, quarantine thresholds. |
| Infrastructure | Event parsing; sourcing client against a local HTTP server (timeouts, circuit breaker, headers); schema conformance of published and consumed events; Pact test for the Sourcing Engine. |

### 17.2 Architecture tests

`HexagonalArchitectureTest` (ArchUnit, 23 rules) checks:

- the layers only depend inward, and no layer is accessed from outside its allowed layers;
- domain code is pure Java and JSpecify;
- application code depends only on domain and application;
- ports are interfaces; services implement inbound ports; adapters implement outbound ports;
- controllers call only inbound ports; Kafka listeners call only use cases;
- nothing sends to Kafka directly (events go through the outbox);
- no package cycles and no dependencies between infrastructure adapters;
- core code never reads the system clock; reservation time is database time;
- dependencies are injected through constructors;
- retries are configured on every listener, and core exceptions are classified.

A first safeguard checks that every layer is actually imported. Without it, a bytecode reader that fails silently would
make the rules pass vacuously.

### 17.3 Nullness

Packages are `@NullMarked`. NullAway runs during compilation for production code. The `nullness` Maven profile enables it and is active by
default on the command line (it is deactivated only when `idea.maven.embedder.version` is set, as in IntelliJ). Test code is excluded.

### 17.4 Integration tests

Run against real PostgreSQL 17, Kafka 4.1 and Redis 7 with Testcontainers (`mvn verify`):

| Class | Covers |
|---|---|
| `ReservationApiIT` | REST contract, status codes, problem format, replay, scopes, validation. |
| `ConcurrencyIT` | One unit under 100 buyers; a hot SKU across centers; simultaneous identical requests; opposite-order multi-line checkouts; payment versus expiration; cancellation versus payment; several expiry workers; duplicate short picks; stock corrections racing reservations. |
| `EventFlowIT` | Redelivered payments; rejections; short picks through retry topics; a saga finished by the recovery job; inventory ordering; dead letters; outbox envelopes; shipment in either order. |
| `KafkaOutageIT` | Reservations and readiness while the broker is frozen; consumers recover. |
| `DatabaseOutageIT` | A silent database gives 503 in bounded time; a connection killed mid-transaction takes effect once. |
| `CdcOutageIT` | Events written and purged while Debezium is paused are still published. |
| `QuarantineIT` | Each quarantine policy and threshold, against the SQL. |
| `AvailabilityIT` | Projection rebuild and ranking; Kafka-fed projection; version ordering; Redis outage. |
| `MaintenanceJobsIT` | Cluster-lock behaviour of expiry and timeout jobs. |

Every integration test ends by checking the invariant that reserved stock equals the sum of active reservations.

### 17.5 Failure injection

Implemented: Redis paused (`AvailabilityIT`), sourcing failing on demand (`FaultySourcing`), and redelivered events.
Not yet implemented: Kafka outage, CDC pause, database failover, pod termination during processing.

## 18. Deployment

- Container image and Kubernetes manifests are not yet in the repository.
- Readiness depends on PostgreSQL only, so a Redis or Kafka outage degrades the service without restarting it.
- Liveness does not depend on downstream systems.
- Graceful shutdown: `server.shutdown=graceful`, 30 s per shutdown phase.
- Pod disruption budget, resource requests and horizontal scaling are to be defined from load tests.
- Virtual threads do not justify unbounded concurrency: pool sizes and rate limits remain explicit.

## 19. Schema evolution

- Schema changes are backward-compatible during rolling deployments.
- Additive changes ship before code that uses them; destructive changes wait until old versions are gone.
- Migrations are Flyway scripts. V1–V5 are included. V4 widens the status check and adds the late-payment table.
- Large-table migrations avoid long exclusive locks; indexes are created with the production volume in mind.
- Event schemas follow the compatibility policy in section 8.4.

## 20. CI/CD quality gates

The pipeline runs, in order: compilation with Java 25; NullAway; unit tests; architecture tests; integration tests; contract
tests; static analysis; dependency and container vulnerability scanning; migration validation; performance regression
checks on allocation paths; deployment manifest validation. Only the first six are configured in this repository, in
`.github/workflows/ci.yml`; contract tests cover the event schemas and the consumer side of the Pact.

### Retention

An hourly job deletes technical records in batches, each committed on its own:

| Table | Deleted when | Property |
|---|---|---|
| `outbox_events` | 7 days old. Debezium reads the write-ahead log and ignores deletes. They are not archived. | `oms.retention.outbox` |
| `processed_events` | 30 days old. Must exceed the retention of the consumed topics. | `oms.retention.processed-events` |
| `idempotency_keys` | Past `expires_at`. | `oms.reservation.idempotency-retention` |

## 21. Operations

Runbooks are required for:

1. Replaying a dead-letter event.
2. Rebuilding the Redis ATP projection (`ProjectAvailabilityUseCase.rebuild`).
3. Recovering a stalled CDC connector.
4. Investigating outbox lag.
5. Releasing quarantine after a stock check (`InventoryAdjusted` with `releaseQuarantine`).
6. Handling a late payment or a `LATE_PAYMENT_OOS` escalation.
7. Reconciling inventory and reservations.
8. Handling a stuck saga.
9. Investigating an `ALLOCATION_TIMEOUT`.
10. Scaling consumers without breaking partition ordering.
11. Cleaning deduplication and idempotency records safely.

## 22. Decisions and open questions

| Topic | Status |
|---|---|
| Java 25 and Spring Boot 4.2 as the target | Adopted. |
| Availability in the same Web MVC application (not WebFlux) | Adopted; a separate read service remains an option for very high read volumes. |
| Outbox archive before deletion | Open. Rows are deleted after 7 days without being archived. |
| Event schema technology | JSON Schema, with BACKWARD compatibility; registry to be chosen with the platform team. |
| Short-pick quarantine | Decided: `BY_REMAINING_STOCK` with threshold 2. |
| Late-payment recovery | Decided: re-reserve, then escalate with `LATE_PAYMENT_OOS`. |
| Multi-item transaction semantics | Decided: all-or-nothing at one center. |
| ShedLock with one leader versus several workers | Decided: ShedLock; the expiry query and row locks already make several workers safe. |
| Numeric SLOs | Open; to be set from load tests. |
