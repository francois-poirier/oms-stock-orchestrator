**English** · [Español](../es/especificacion-funcional.md) · [Français](../fr/specification-fonctionnelle.md)

# Functional Specification — OMS Stock & Reservation Orchestrator

| | |
|---|---|
| Version | 1.1 (aligned with the implementation; the 1.0 draft is in the git history) |
| Audience | Product owners, business analysts, architects, developers, QA, operations |
| Companion documents | [Technical specification](technical-specification.md) · [Architecture](architecture.md) · [Sequence diagrams](sequence-diagrams.md) |

## 1. Purpose

The OMS Stock & Reservation Orchestrator provides real-time stock availability, prevents overselling, holds stock during
checkout, and coordinates fulfillment across stores and warehouses. It is the authoritative service for reservation state.
It publishes inventory and order events for downstream systems.

### 1.1 Objectives

- Expose accurate Available-to-Promise (ATP) to digital and store channels.
- Prevent overselling under high concurrency.
- Hold stock temporarily during checkout.
- Convert a temporary hold into a definitive one after payment.
- Release abandoned or expired holds automatically.
- Recover from physical stock discrepancies by re-sourcing to another center.
- Keep Web, App, POS, WMS and ERP synchronized through events.
- Keep a complete trace of every reservation and stock change.

### 1.2 Scope

**In scope:** ATP queries by SKU and fulfillment center; selecting an eligible center; SOFT reservations and their
confirmation as HARD; expiration, cancellation and shipment; processing payment events; short picks; quarantine of
unreliable stock; re-sourcing; event publication through a transactional outbox; idempotent consumption; dead-letter
handling.

**Out of scope:** payment authorization and capture; picking execution; physical inventory management inside ERP or WMS;
customer authentication; pricing, promotions and taxation; shipment planning and last-mile delivery; checkout user
interface; ERP financial posting.

### 1.3 Actors and external systems

| Actor or system | Responsibility |
|---|---|
| Customer | Checks availability and starts checkout through Web or App. |
| Store associate | Checks stock, sells at the POS, picks with a PDA. |
| API gateway / BFF | Authenticates, rate-limits and routes synchronous requests. |
| Sourcing engine | Chooses the best eligible fulfillment center. |
| Payment gateway | Authorizes payments and publishes their outcome. |
| WMS / store systems | Execute picking and report short picks and shipments. |
| ERP (SAP) | Holds the master physical stock and inventory adjustments. |
| Kafka | Transports inventory, reservation, payment and fulfillment events. |
| Redis | Serves low-latency ATP projections. |
| PostgreSQL | Stores stock, reservations, outbox records, deduplication keys and sagas. |

## 2. Core concepts

**Physical stock** is the quantity recorded for a SKU at a center.

**Available-to-Promise (ATP)** is what can be sold, unless a more specific policy applies:

```text
ATP = physical quantity - reserved quantity - quarantined quantity - safety stock     (never below zero)
```

A reservation is accepted only if PostgreSQL confirms sufficient ATP. Redis is a read model and never decides a reservation.

**Reservation.** A checkout (cart or order) can contain several SKU lines. Each line is one reservation row at one center.
All lines of a checkout share a **reservation group**, identified by the `reservationId` that the API exposes. Each line
has its own `lineId`.

**Reservation states**

| State | Meaning |
|---|---|
| SOFT | Temporary checkout hold with an expiration time. |
| HARD | Confirmed after payment. Holds stock until shipment, cancellation or the allocation timeout. |
| EXPIRED | A SOFT hold released after its TTL. |
| CANCELLED | Cancelled before fulfillment (by a request or a payment rejection). |
| CANCELLED_SHORT_PICK | A HARD line invalidated because the item was not found at its center. |
| FULFILLED | Goods left the center; the hold has been consumed by the shipment. |
| ALLOCATION_TIMED_OUT | A HARD line that no shipment was reported for within the allocation TTL, and that was released by the safety net. |

Transitions:

```text
SOFT -> HARD | EXPIRED | CANCELLED
HARD -> FULFILLED | CANCELLED | CANCELLED_SHORT_PICK | ALLOCATION_TIMED_OUT
CANCELLED_SHORT_PICK -> (a new HARD line at another center)
```

Terminal states never move back to an active state. Re-sourcing creates a new line; it never reactivates the failed one.

## 3. Business rules

| ID | Rule |
|---|---|
| BR-001 | PostgreSQL is authoritative for accepting reservations. |
| BR-002 | Redis ATP is an eventually consistent read model. |
| BR-003 | Reserved quantity never becomes negative. |
| BR-004 | A successful reservation has a committed outbox event. |
| BR-005 | A released reservation returns exactly its allocated quantity. |
| BR-006 | SOFT reservations expire through their TTL. HARD reservations do not, except through the allocation timeout (BR-016). |
| BR-007 | A HARD reservation has no checkout expiration time. It ends with a shipment, a cancellation, a short pick or the allocation timeout. |
| BR-008 | Terminal states are immutable. |
| BR-009 | A failed center is excluded from immediate re-sourcing. |
| BR-010 | Quarantined stock is not part of ATP. |
| BR-011 | Duplicate commands or events never duplicate an inventory change. |
| BR-012 | Database time is the reference for expiration. |
| BR-013 | Every stock change is attributable to a command, an event, a reservation or a reconciliation. |
| BR-014 | SKU, center and quantity of a line never change after creation. |
| BR-015 | No asynchronous projection overrides a newer authoritative inventory version. |
| BR-016 | A confirmed reservation that is never reported as shipped is released after the allocation TTL (14 days by default) and escalated. |
| BR-017 | A cancelled checkout is never revived by a payment; the payment is escalated for a decision. |
| BR-018 | A shipment reduces reserved and physical stock together, exactly once per goods issue. |

## 4. Functional requirements

Requirement IDs are stable. Requirements that changed during implementation are marked *(revised)*; new ones are marked *(new)*.

### 4.1 Availability

- **FR-AVL-001** The system returns ATP for a SKU at one or more eligible centers.
- **FR-AVL-002** Availability supports a destination postal code, which ranks centers by proximity.
- **FR-AVL-003** Responses carry the projection timestamp (`asOf`).
- **FR-AVL-004** The read API reports only non-quarantined stock as sellable.
- **FR-AVL-005** A stale or unavailable projection never authorizes a reservation.
- **FR-AVL-006** Projections can be rebuilt from authoritative stock.
- **FR-AVL-007** *(new)* If a SKU exists but its projection has no data, the API answers "temporarily unavailable" (503), not "unknown SKU" and not "sold out".

### 4.2 Sourcing

- **FR-SRC-001** The orchestrator asks for the best center for the SKU, quantity and destination.
- **FR-SRC-002** Sourcing considers stock eligibility, center status, fulfillment capability and excluded centers.
- **FR-SRC-003** Re-sourcing excludes the center where the short pick happened.
- **FR-SRC-004** If the chosen center loses its stock before the reservation, another eligible center may be tried.
- **FR-SRC-005** If no center can serve the request, the result is an explicit out-of-stock answer.

### 4.3 Temporary reservation (checkout)

- **FR-RSV-001** A reservation request contains at least the SKU, quantity, cart or order reference and destination.
- **FR-RSV-002** A reservation succeeds only if an atomic database statement confirms sufficient ATP.
- **FR-RSV-003** A successful checkout creates SOFT lines.
- **FR-RSV-004** A SOFT line has a configurable TTL, 15 minutes by default.
- **FR-RSV-005** The response contains the reservation ID, the center, the status, the lines and the expiration time.
- **FR-RSV-006** Each reservation and its outbox events are committed in one transaction.
- **FR-RSV-007** Concurrent requests never reduce available stock below zero.
- **FR-RSV-008** Repeated requests with the same idempotency key never allocate stock twice.
- **FR-RSV-009** Zero and negative quantities are rejected.
- **FR-RSV-010** *(revised)* A multi-line checkout is all-or-nothing and is placed at a single center. Partial allocation is not supported.

### 4.4 Payment confirmation

- **FR-PAY-001** The system consumes `PaymentConfirmed` events.
- **FR-PAY-002** Each event takes effect once, even if delivered several times.
- **FR-PAY-003** A valid confirmation moves the active SOFT lines of the checkout to HARD.
- **FR-PAY-004** Confirmation removes the expiration time.
- **FR-PAY-005** The state change and the `OrderReadyForPicking` event are committed in one transaction.
- **FR-PAY-006** Confirming an order that is already HARD (or was short-picked or shipped) is an idempotent success.
- **FR-PAY-007** *(revised)* A payment received after expiration does not silently reserve stock; it starts the late-payment recovery (FR-PAY-008).
- **FR-PAY-008** *(revised)* Late-payment recovery: if the checkout expired, stock is reserved again, first at the original center and then at another center chosen by sourcing. If stock is no longer available, the order is escalated with reason `LATE_PAYMENT_OOS` for a refund or a backorder. The recovery is retried until it succeeds or its attempts run out.
- **FR-PAY-009** A `PaymentRejected` event releases the active SOFT lines.
- **FR-PAY-010** *(new)* A payment for a cancelled checkout is escalated with reason `LATE_PAYMENT` and never reserves stock (BR-017).

### 4.5 Expiration and release

- **FR-EXP-001** SOFT lines whose expiration time is earlier than database time are identified.
- **FR-EXP-002** Only one scheduler instance runs an expiry batch at a time.
- **FR-EXP-003** Batches are bounded, 500 lines by default.
- **FR-EXP-004** Expiration changes the line to EXPIRED, decrements reserved stock and writes `StockReleased`, in one transaction.
- **FR-EXP-005** Reprocessing an expired line never releases stock twice.
- **FR-EXP-006** The scheduler runs every 30 seconds by default.
- **FR-EXP-007** Expiration is safe with several application instances.
- **FR-EXP-008** A failed checkout does not block the others in the batch.

### 4.6 Short pick and re-sourcing

- **FR-SPK-001** The system consumes `ShortPickReported` events.
- **FR-SPK-002** The event identifies the order, SKU, missing quantity, failed center and event ID.
- **FR-SPK-003** Duplicate short-pick events never cause a second compensation or reallocation.
- **FR-SPK-004** The failed line moves to CANCELLED_SHORT_PICK.
- **FR-SPK-005** *(revised)* Stock is quarantined according to the quarantine policy (section 6.1). By default only the missing units are removed from ATP, and the whole balance is blocked when little stock would remain.
- **FR-SPK-006** A cycle count is requested from the center (`CycleCountRequested`) for every short pick. *(new)*
- **FR-SPK-007** The system asks for an alternative center that excludes the failed one.
- **FR-SPK-008** The replacement HARD line is created with an atomic stock update.
- **FR-SPK-009** A successful re-sourcing publishes `OrderReassigned`.
- **FR-SPK-010** The replacement keeps the link to the original order and the failed line.
- **FR-SPK-011** If re-sourcing fails, the order is escalated with `FulfillmentException`. Sourcing outages are retried up to the configured number of attempts first.
- **FR-SPK-012** Reassignment is never reported before the replacement commits.

### 4.7 Cancellation

- **FR-CAN-001** Authorized systems can cancel a reservation.
- **FR-CAN-002** Cancelling an active reservation releases its stock exactly once.
- **FR-CAN-003** The cancellation and its `StockReleased` event are atomic.
- **FR-CAN-004** Cancelling a terminal reservation is idempotent.
- **FR-CAN-005** Cancelling a released or fulfilled reservation does not change stock.

### 4.8 Shipment and allocation timeout *(new)*

- **FR-SHP-001** The system consumes `ShipmentConfirmed` events from the fulfillment domain.
- **FR-SHP-002** A shipment moves the matching HARD line to FULFILLED and removes its units from reserved and physical stock in one statement, so ATP does not change (BR-018).
- **FR-SHP-003** A shipment must match the reserved quantity. Any other quantity is an error and goes to the dead-letter topic.
- **FR-SHP-004** A shipment that is reported twice has no further effect.
- **FR-SHP-005** A HARD line with no shipment after the allocation TTL (14 days by default) moves to ALLOCATION_TIMED_OUT, releases its stock and is escalated with reason `ALLOCATION_TIMEOUT`.

### 4.9 Inventory updates

- **FR-INV-001** The system consumes physical stock and adjustment events from trusted sources.
- **FR-INV-002** Updates preserve reserved quantities unless a correction explicitly says otherwise.
- **FR-INV-003** Every update recalculates ATP and publishes `AtpChanged`.
- **FR-INV-004** Out-of-order events are detected with the source version (`sourceVersion`). An older version is ignored.
- **FR-INV-005** Quarantined stock stays unsellable until an authorized adjustment releases it.
- **FR-INV-006** Negative physical stock may be recorded for reconciliation; sellable ATP is never negative.

### 4.10 Event processing

- **FR-EVT-001** Every consumed event carries a globally unique `eventId`.
- **FR-EVT-002** Processed event IDs are stored under a unique constraint.
- **FR-EVT-003** An event and its business changes are handled in one local transaction.
- **FR-EVT-004** Retriable failures use non-blocking retry topics with exponential backoff and jitter.
- **FR-EVT-005** Exhausted or invalid events go to a dead-letter topic.
- **FR-EVT-006** Operators can inspect and replay dead letters.
- **FR-EVT-007** Events of the same aggregate use a stable partition key.
- **FR-EVT-008** Consumers tolerate duplicate delivery.
- **FR-EVT-009** Event schemas are versioned and backward-compatible (see section 9 of the technical specification).

## 5. Use cases

**UC-01 Check availability.** Precondition: valid SKU and destination. Main flow: the API validates the request, the
system reads the ATP projection, applies center and fulfillment eligibility, and returns the available quantity and
options. Alternatives: unknown SKU → not found; projection unavailable → controlled 503, never invented availability.

**UC-02 Create a SOFT reservation.** Main flow: the customer starts checkout; the orchestrator asks sourcing for the best
center; PostgreSQL conditionally increments reserved stock for each line; SOFT lines with TTL are inserted with their
`StockReserved` and `AtpChanged` events; the transaction commits; the API answers; CDC publishes the events and the ATP
projection is updated. Failures: an insufficient conditional update → 409 and nothing is retained; a failed transaction
retains neither reservation nor event; delayed publication never affects the authoritative database.

**UC-03 Confirm payment.** The consumer registers the event ID, the SOFT lines become HARD, the expiration is cleared and
`ReservationConfirmed` and `OrderReadyForPicking` are written to the outbox in the same transaction. If the checkout had
already expired, UC-06 applies instead.

**UC-04 Expire an abandoned checkout.** One scheduler instance holds the cluster lock, selects a bounded batch of
overdue SOFT lines, and releases each checkout in its own transaction after re-checking its state.

**UC-05 Recover from a short pick.** WMS publishes `ShortPickReported`. The consumer deduplicates the event, cancels the
failed line, quarantines stock according to the policy, requests a cycle count, asks sourcing for another center
(excluding every failed center), creates a new HARD line and publishes `OrderReassigned`. If no replacement exists, a
`FulfillmentException` is published for cancellation or manual handling.

**UC-06 Recover a late payment.** A payment arrives for a checkout whose lines expired. The system tries to reserve the
same SKUs again at the original center, then at other centers suggested by sourcing. The result is a HARD line and an
`OrderReadyForPicking`, or a `LATE_PAYMENT_OOS` escalation when nothing is left. A cancelled checkout is escalated, never
revived (BR-017).

**UC-07 Ship an order.** The fulfillment system reports `ShipmentConfirmed`. The HARD line becomes FULFILLED and its units
leave reserved and physical stock together (FR-SHP-002).

**UC-08 Time out an unshipped allocation.** A scheduled safety net finds HARD lines older than the allocation TTL, releases
them and publishes `FulfillmentException` with reason `ALLOCATION_TIMEOUT` so that someone checks the order.

## 6. Policies

### 6.1 Short-pick quarantine

`oms.reservation.quarantine-policy` selects one of three values:

| Policy | Behaviour | When to use |
|---|---|---|
| `BLOCK_ALL` | The whole SKU-center balance is unsellable until a correction releases it. | Messy or unreliable stock, such as a lost batch. |
| `MISSING_UNITS` | Only the missing units leave ATP. | High-demand periods, when available stock is valuable. |
| `BY_REMAINING_STOCK` *(default)* | Only the missing units leave ATP, unless at most `quarantine-threshold` (2) units would remain sellable; then the whole balance is blocked. | Balances between both extremes. |

Every short pick also requests a cycle count, so the discrepancy is checked on the shelf.

### 6.2 Allocation timeout

The allocation TTL (`oms.reservation.hard-allocation-ttl`, 14 days by default) must be longer than the longest real
delivery time. A shorter value risks releasing stock for an order that is still being prepared.

## 7. External interfaces

### 7.1 REST API

All requests need a bearer token. Writes need the scopes `reservations:write` (create) or `reservations:cancel`
(cancel). Requests that change stock require an `Idempotency-Key` header. Each response carries `X-Correlation-Id`.

**Create a reservation** — `POST /api/v1/reservations`

```json
{
  "cartId": "cart-123",
  "orderId": "order-456",
  "items": [{ "sku": "SKU-001", "quantity": 1 }],
  "destination": { "country": "ES", "postalCode": "28001" }
}
```

Response `201 Created` (or `200 OK` for a repeated request with the same key and payload):

```json
{
  "reservationId": "4f620f5b-6d93-402a-a073-0af36ce8689f",
  "status": "SOFT",
  "centerId": "MADRID-01",
  "expiresAt": "2026-12-23T12:15:00Z",
  "createdAt": "2026-12-23T12:00:00Z",
  "orderId": "order-456",
  "cartId": "cart-123",
  "items": [
    {"lineId": "a81d8c3d-2620-48c5-85e1-5f2ba85a27da", "sku": "SKU-001", "quantity": 1,
     "status": "SOFT", "centerId": "MADRID-01", "replacesLineId": null}
  ]
}
```

**Other endpoints**

| Method and path | Purpose |
|---|---|
| `GET /api/v1/reservations/{reservationId}` | Status, center, lines and times. |
| `POST /api/v1/reservations/{reservationId}/cancel` | Cancels the active lines. Idempotent. |
| `GET /api/v1/availability?sku=&quantity=&postalCode=` | ATP per center, ranked by proximity. Eventually consistent. |
| `GET /actuator/health/readiness` | Readiness. Requires no token. |

**Availability response**

```json
{
  "sku": "SKU-001",
  "requestedQuantity": 1,
  "available": true,
  "totalAtp": 12,
  "asOf": "2026-12-23T12:00:00Z",
  "options": [{ "centerId": "MADRID-01", "atp": 4, "fulfillmentType": "SHIP_FROM_STORE" }]
}
```

### 7.2 Status codes

| Condition | Status |
|---|---|
| Reservation created | 201 |
| Repeated request with the same key and payload | 200 |
| Invalid request | 400 |
| Missing or invalid token | 401 |
| Token without the required scope | 403 |
| Unknown reservation or unknown SKU | 404 |
| Insufficient stock, or illegal state transition | 409 |
| Idempotency key reused with a different payload | 422 |
| A dependency is unavailable | 503 |

### 7.3 Problem format

Errors follow RFC 9457. Every problem carries a stable `code`, the `correlationId` and the `instance` path.

```json
{
  "type": "https://example.com/problems/insufficient-stock",
  "title": "Insufficient stock",
  "status": 409,
  "detail": "The requested quantity is no longer available.",
  "instance": "/api/v1/reservations",
  "correlationId": "7f8c2f0e-3f0b-4a53-9c1c-0d0a5c1a2b3c",
  "code": "OMS_STOCK_001"
}
```

| Code | Status | Meaning |
|---|---|---|
| `OMS_REQ_001` | 400 | Invalid request. |
| `OMS_REQ_002` | 422 | Idempotency key reused with a different payload. |
| `OMS_SEC_001` | 401 | Authentication required. |
| `OMS_SEC_002` | 403 | Operation not granted by the token. |
| `OMS_STOCK_001` | 409 | Insufficient stock. |
| `OMS_STOCK_002` | 404 | Unknown SKU. |
| `OMS_RSV_001` | 404 | Reservation not found. |
| `OMS_RSV_002` | 409 | Illegal reservation transition. |
| `OMS_SYS_001` | 503 | Dependency unavailable; safe to retry. |
| `OMS_SYS_002` | 500 | Unexpected error; details are logged, not returned. |

Business errors are distinguishable from transient infrastructure errors. Internal details and personal data are never returned.

### 7.4 Events

#### Envelope

Every event has the same envelope. The `eventId` is the deduplication key.

```json
{
  "eventId": "6a53f7e8-d291-452d-b5a0-333da4972004",
  "eventType": "OrderReadyForPicking",
  "eventVersion": 1,
  "occurredAt": "2026-12-23T12:00:00Z",
  "producer": "oms-reservation-orchestrator",
  "correlationId": "ce2592d2-fb7e-4329-ba76-50414b29eb98",
  "causationId": "ffd5761c-a228-47cf-a558-741370cc79b1",
  "aggregateType": "order",
  "aggregateId": "order-456",
  "payload": {}
}
```

#### Published events

| Event | Topic | Trigger | Payload highlights |
|---|---|---|---|
| StockReserved | `oms.reservation.events` | SOFT line created | line, checkout, SKU, quantity, center, expiration |
| ReservationConfirmed | `oms.reservation.events` | SOFT → HARD | line, order, SKU, quantity, center |
| ReservationFulfilled | `oms.reservation.events` | Shipment | line, SKU, quantity, center |
| StockReleased | `oms.reservation.events` | Expiration, cancellation, payment rejection, short pick or allocation timeout | line, quantity, center, `reason` |
| OrderReadyForPicking | `oms.order.events` | Payment confirmed | order, checkout, center, items |
| OrderReassigned | `oms.order.events` | Re-sourcing succeeded | order, original center, new center, failed and new line IDs |
| FulfillmentException | `oms.order.events` | Re-sourcing failed, late payment, allocation timeout | order, SKU, quantity, failed center, `reason` |
| CycleCountRequested | `oms.stock.events` | Short pick | SKU, center, missing quantity, whether blocked |
| AtpChanged | `oms.stock.events` | Any stock change | SKU, center, ATP, version, update time |

`FulfillmentException` reasons: `NO_ALTERNATIVE_CENTER`, `SOURCING_UNAVAILABLE`, `LATE_PAYMENT`, `LATE_PAYMENT_OOS`,
`ALLOCATION_TIMEOUT`. `StockReleased` reasons: `EXPIRED`, `CANCELLED`, `PAYMENT_REJECTED`, `SHORT_PICK`,
`ALLOCATION_TIMEOUT`.

#### Consumed events

| Event | Topic | Required behaviour |
|---|---|---|
| PaymentConfirmed | `payments.events` | Confirm the checkout idempotently (FR-PAY). Optional `reservationId` and `paymentId`. |
| PaymentRejected | `payments.events` | Release the active SOFT lines. |
| ShortPickReported | `fulfillment.events` | Quarantine, compensate and re-source (FR-SPK). |
| ShipmentConfirmed | `fulfillment.events` | Fulfill and deduct once (FR-SHP). Requires `sourceVersion`. |
| PhysicalStockUpdated | `inventory.source.events` | Set the physical quantity and safety stock if the version is newer. |
| InventoryAdjusted | `inventory.source.events` | Apply a delta, optionally releasing quarantine, if the version is newer. |

The formal schemas are in [`contracts/events`](../../contracts/events) and [`contracts/asyncapi.yaml`](../../contracts/asyncapi.yaml).
They are proposals until the owning teams confirm them.

## 8. Security and audit

- Authenticate every external request with OAuth 2.0 bearer tokens (JWT). Local development may disable this with the `local` profile only.
- Authorize cancellation, quarantine release, replay and administrative operations with separate scopes.
- Encrypt traffic in transit and keep credentials in an approved secret store.
- Record who or what made every manual stock correction.
- Put the correlation ID in responses, logs and events.
- Do not store payment card data.
- Redact personal data from logs and telemetry.
- Apply retention policies to business, audit, deduplication and dead-letter records. Implemented for deduplication records; dead letters follow the topic retention set by the
  platform, and business and audit records are not yet covered.

## 9. Acceptance criteria

| ID | Criterion |
|---|---|
| AC-01 | Concurrency: with one unit and many simultaneous requests, exactly one succeeds and ATP never becomes negative. |
| AC-02 | Idempotency: duplicate commands with the same key and payload create one reservation and one allocation. |
| AC-03 | Atomic publication: a committed reservation has its outbox event; a rolled-back one has none. |
| AC-04 | Expiration: one execution moves an expired SOFT line to EXPIRED, releases its quantity once and publishes `StockReleased`. |
| AC-05 | Payment: duplicate `PaymentConfirmed` events produce one HARD reservation and one picking instruction. |
| AC-06 | Short pick: a valid alternative center cancels the failed line, excludes the failed center, creates one HARD line and publishes the reassignment. |
| AC-07 | Projection recovery: after Redis data loss, the ATP projection is rebuilt without changing reservations. |
| AC-08 | Shipment: a shipment and its inventory update deduct once, in either arrival order. |
| AC-09 | Late payment: a payment after expiration reserves again when stock exists, and escalates when it does not. |

## 10. Open business decisions

Decided in this version: the multi-line policy (all-or-nothing at one center), the late-payment recovery, the short-pick
quarantine policy, the post-shipment stock rule and the allocation timeout.

Still open:

- Whether split fulfillment across several centers is allowed.
- Partial allocation for multi-line checkouts.
- Who informs the customer about reassignments or cancellations.
- Approval thresholds for manual inventory corrections.
- Whether the TTL differs by channel or payment method.
- The maximum number of re-sourcing attempts (10 by default, to be confirmed).
- Retention of the outbox after publication.
- Numeric SLOs for latency, projection lag and recovery (see the technical specification).
