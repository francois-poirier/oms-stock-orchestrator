**English** · [Español](../es/diagramas-de-secuencia.md) · [Français](../fr/diagrammes-de-sequence.md)

# Sequence diagrams — critical flows

Each diagram shows the interactions between the API, the OMS, PostgreSQL, Kafka and other systems. The rules behind them
are in the [functional specification](functional-specification.md) and the [technical specification](technical-specification.md).
The diagrams are Mermaid and render on GitHub, GitLab and most Markdown viewers.

| # | Flow | Covers |
|---|---|---|
| 1 | Checkout, payment, picking | SOFT → HARD, outbox, ATP projection |
| 2 | Short pick and re-sourcing | Saga, quarantine, cycle count |
| 3 | Abandoned checkout | Expiration batch under a cluster lock |
| 4 | Late payment | Recovery through sourcing or escalation |
| 5 | Shipment and allocation timeout | FULFILLED, deduction once, safety net |

---

## 1. Checkout, payment and picking

```mermaid
sequenceDiagram
    autonumber
    actor Customer as Customer (web or app)
    participant GW as API gateway
    participant Src as Sourcing engine
    participant OMS as OMS
    participant DB as PostgreSQL
    participant CDC as Debezium
    participant K as Kafka
    participant R as Redis
    participant Pay as Payment gateway
    participant WMS as WMS

    Note over Customer, R: Phase 1 - SOFT reservation at checkout
    Customer->>GW: POST /api/v1/reservations (SKU, postal code, quantity)
    GW->>OMS: create reservation (Idempotency-Key)
    OMS->>Src: best centers for SKU and destination
    Src-->>OMS: MADRID-01 first
    Note right of OMS: Local transaction
    OMS->>DB: UPDATE inventory_stock with reserved_qty + qty WHERE ATP >= qty
    DB-->>OMS: one row updated
    OMS->>DB: INSERT stock_reservations (SOFT, expires in 15 min)
    OMS->>DB: INSERT outbox (StockReserved, AtpChanged)
    OMS->>DB: INSERT idempotency result, COMMIT
    OMS-->>GW: 201 Created with reservationId and expiresAt
    GW-->>Customer: stock held, proceed to payment

    Note over DB, R: Propagation (CQRS)
    DB-->>CDC: committed outbox rows from WAL
    CDC->>K: publish StockReserved and AtpChanged
    K->>OMS: AtpChanged consumed by the projection listener
    OMS->>R: write ATP if version is newer

    Note over Customer, WMS: Phase 2 - payment and picking
    Customer->>Pay: pay
    Pay->>K: PaymentConfirmed (eventId, orderId)
    K->>OMS: consume PaymentConfirmed
    Note right of OMS: Local transaction
    OMS->>DB: INSERT processed_events (eventId), duplicate check
    OMS->>DB: SELECT ... FOR UPDATE checkout lines
    OMS->>DB: UPDATE lines SET status HARD, expires_at NULL
    OMS->>DB: INSERT outbox (ReservationConfirmed, OrderReadyForPicking), COMMIT
    DB-->>CDC: committed rows
    CDC->>K: publish to oms.order.events
    K->>WMS: picking order for MADRID-01
```

## 2. Short pick and re-sourcing

```mermaid
sequenceDiagram
    autonumber
    participant PDA as Store associate (PDA)
    participant WMS as WMS or store adapter
    participant K as Kafka
    participant OMS as OMS
    participant DB as PostgreSQL
    participant Src as Sourcing engine

    PDA->>WMS: short pick for order, SKU, MADRID-01, 1 unit missing
    WMS->>K: ShortPickReported (eventId, orderId, SKU, centerId)
    K->>OMS: consume (retry topics on transient failure)

    Note right of OMS: Transaction A - compensate the failed center
    OMS->>DB: INSERT processed_events, duplicate check
    OMS->>DB: lock the lines of the order for this SKU at MADRID-01
    OMS->>DB: line HARD to CANCELLED_SHORT_PICK
    OMS->>DB: quarantine per policy, release reserved units
    OMS->>DB: INSERT fulfillment_sagas (RESOURCING), the event ID is the saga ID
    OMS->>DB: INSERT outbox (StockReleased, AtpChanged, CycleCountRequested), COMMIT

    Note over OMS, Src: Outside any transaction
    OMS->>Src: candidates for SKU, excluding MADRID-01
    alt Sourcing answers with a center
        Src-->>OMS: ALMACEN-CENTRAL

        Note right of OMS: Transaction B - replacement
        OMS->>DB: lock saga, still RESOURCING
        OMS->>DB: reserve at ALMACEN-CENTRAL, atomic update
        OMS->>DB: INSERT new HARD line linked to the failed line
        OMS->>DB: saga to REASSIGNED, INSERT outbox (OrderReassigned, AtpChanged), COMMIT
        DB-->>K: via CDC, OrderReassigned to oms.order.events
        K->>WMS: new picking order at ALMACEN-CENTRAL
    else Sourcing is down
        Src-->>OMS: unavailable
        OMS->>DB: attempt counter +1, saga stays RESOURCING
        Note over OMS: the redelivery or the resume job retries it
    else No center has stock
        Src-->>OMS: empty list
        OMS->>DB: saga to FAILED, INSERT outbox (FulfillmentException NO_ALTERNATIVE_CENTER)
        DB-->>K: via CDC, exception for manual handling or cancellation
    end
```

## 3. Abandoned checkout

```mermaid
sequenceDiagram
    autonumber
    participant Job as Expiry job (every 30 s)
    participant Lock as ShedLock table
    participant DB as PostgreSQL
    participant CDC as Debezium
    participant K as Kafka
    participant R as Redis

    Job->>Lock: acquire releaseExpiredSoftReservations
    Lock-->>Job: acquired (other pods skip this run)
    Job->>DB: SELECT SOFT lines with expires_at before now, LIMIT 500
    DB-->>Job: 45 checkouts

    loop each checkout, in its own transaction
        Job->>DB: lock the checkout lines
        Job->>DB: re-check SOFT and deadline under the lock
        Job->>DB: lines to EXPIRED, reserved_qty - quantity
        Job->>DB: INSERT outbox (StockReleased, AtpChanged), COMMIT
    end

    DB-->>CDC: committed rows
    CDC->>K: StockReleased and AtpChanged
    K->>R: projection listener writes the restored ATP
```

## 4. Late payment

```mermaid
sequenceDiagram
    autonumber
    participant Pay as Payment gateway
    participant K as Kafka
    participant OMS as OMS
    participant DB as PostgreSQL
    participant Src as Sourcing engine

    Note over Pay, DB: The checkout expired 16 minutes earlier
    Pay->>K: PaymentConfirmed (orderId, paymentId)
    K->>OMS: consume

    alt Checkout is SOFT or HARD (the payment is on time)
        OMS->>DB: confirm as in diagram 1
    else Every line is EXPIRED (late payment)
        Note right of OMS: Transaction 1
        OMS->>DB: register event, lock lines
        OMS->>DB: INSERT late_payment_sagas (RESERVING)
        OMS->>DB: COMMIT
        OMS->>Src: candidates, starting with the original center
        Note right of OMS: Transaction 2
        OMS->>DB: lock saga, reserve each line at the chosen center
        OMS->>DB: insert HARD lines linked to the expired ones
        OMS->>DB: saga to RESERVED, INSERT outbox (ReservationConfirmed, OrderReadyForPicking), COMMIT
    else Every line is CANCELLED
        OMS->>DB: INSERT outbox (FulfillmentException LATE_PAYMENT)
        Note over OMS: nothing is reserved, someone decides the refund
    end

    alt No center has stock
        OMS->>DB: saga to FAILED, INSERT outbox (FulfillmentException LATE_PAYMENT_OOS)
        Note over OMS: refund workflow or backorder
    end
```

## 5. Shipment and allocation timeout

```mermaid
sequenceDiagram
    autonumber
    participant WMS as WMS or store
    participant ERP as ERP inventory feed
    participant K as Kafka
    participant OMS as OMS
    participant DB as PostgreSQL
    participant Job as Timeout job (hourly)

    par Shipment reported
        WMS->>K: ShipmentConfirmed (orderId, SKU, quantity, sourceVersion 2)
        K->>OMS: consume
        OMS->>DB: lock lines, line HARD to FULFILLED
        OMS->>DB: UPDATE reserved_qty - qty, physical_qty - qty only if the stored version is older than 2
        OMS->>DB: INSERT outbox (ReservationFulfilled, AtpChanged), COMMIT
    and Stock snapshot from the ERP
        ERP->>K: PhysicalStockUpdated (physical, sourceVersion 2)
        K->>OMS: consume
        OMS->>DB: UPDATE physical_qty only if stored version is older than 2
        Note over OMS, DB: Whichever arrives first, the units are deducted once
    end

    Note over Job, DB: Safety net, for shipments that never arrive
    Job->>DB: SELECT HARD lines not updated for 14 days
    loop each checkout
        Job->>DB: lines to ALLOCATION_TIMED_OUT, release reserved units
        Job->>DB: INSERT outbox (StockReleased ALLOCATION_TIMEOUT, FulfillmentException ALLOCATION_TIMEOUT)
    end
```
