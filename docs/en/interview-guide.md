**English** · [Español](../es/guia-entrevista.md) · [Français](../fr/guide-entretien.md)

# Technical interview guide — Tech Lead / Architect (Reservation and Stock Orchestrator)

This guide contains three interview questions for a Tech Lead / Architect role on an Order Management System built with
Java, Spring Boot and Apache Kafka. Each question has a scenario and a model answer. The answers refer to the design in
the [architecture](architecture.md) document.

---

## Question 1: High concurrency, protecting legacy systems and zero overselling

### Scenario

> *"It is 22:00 on the Thursday before Black Friday. We launch a flash sale of a console with only 500 units across our
> central warehouse and 30 stores. In 10 seconds 80,000 users open the product page and 5,000 press 'Buy' almost at the
> same time. Meanwhile, store tills keep selling and report to our central SAP every few seconds. How do you keep the system
> up, avoid overloading SAP with queries, and make sure we don't sell 540 consoles when we only have 500?"*

### Model answer

SAP is designed for transactional consistency and accounting, not for thousands of concurrent queries per second. The
solution has three parts:

1. **Protect reads (CQRS and a distributed cache).**
   - The web and the app never query SAP or the transactional database.
   - SAP and the tills publish stock changes as events on **Apache Kafka**. A projection calculates the Available-to-Promise
     (ATP) and writes it to a **Redis** cluster. This absorbs 80,000 simultaneous queries with latencies under 30 ms.

2. **Protect SAP from write peaks (backpressure and controlled ingestion).**
   - When 5,000 purchase attempts arrive within seconds, confirmed orders are queued asynchronously on **Kafka**.
   - A consumer feeds them to SAP at a controlled rate, for example 20–50 orders per second, so the peak never reaches
     the core system.

3. **Guarantee zero overselling (atomicity and a safety buffer).**
   - **Mutual exclusion without a bottleneck:** the reservation service avoids heavy distributed locks. It runs one
     conditional update in the database that creates a temporary (`SOFT`) reservation with a time limit:
     `UPDATE inventory_stock SET reserved_qty = reserved_qty + 1 WHERE sku = ? AND center_id = ? AND (physical_qty - reserved_qty - safety_stock) >= 1`.
     Exactly one row changes, or the request fails with insufficient stock.
   - **Safety buffer:** units in stores carry a buffer that absorbs the delay between a customer taking an item from the
     shelf and the till registering it.

---

## Question 2: Distributed consistency and failure in the middle of a transaction

### Scenario

> *"At the critical moment: the user presses 'Pay', the reservation service decrements the console in the database and must
> notify the order orchestrator and the payment engine over Kafka. In the millisecond between the database commit and the
> Kafka send, the Kubernetes pod restarts because of a memory spike (`OOMKilled`). What happens to that unit of stock, and how
> do you write the Spring Boot code so this scenario cannot cause an inconsistency?"*

### Model answer

If the code published to Kafka directly after saving to the database, we would have a **dual write** problem: the unit
would be decremented in the database, but the event might never reach Kafka, leaving an orphaned order.

To make that scenario impossible, the system uses the **transactional outbox with CDC (Change Data Capture)**:

1. **Atomic persistence in a single transaction (`@Transactional`):**
   - Instead of calling `kafkaTemplate.send()` from the service, the event is written to an `outbox_events` table **in the
     same local transaction** that decrements `inventory_stock` and creates the row in `stock_reservations`.

2. **Deterministic behaviour on failure:**
   - **If the pod dies before the `COMMIT`:** the database rolls the whole transaction back. The stock is not decremented and
     no event is stored. Full consistency.
   - **If the pod dies just after the `COMMIT`:** the stock is decremented, and the event is already durably stored in
     `outbox_events`.

3. **Guaranteed publication and idempotency:**
   - A **Debezium** connector reads the database transaction log asynchronously and publishes the outbox rows to **Kafka** as
     soon as it is running.
   - CDC delivers *at least once*, so a restart may resend a message. Every consumer therefore enforces **strict
     idempotency**: it checks the unique `eventId` in a `processed_events` table before running any business logic.

---

## Question 3: Technical leadership, production incident and operations

### Scenario

> *"You are the Tech Lead, and the system is already in production. It is a Monday sale and the Director of Operations
> calls, angry: the system says there is stock in store, customers buy for pickup within 2 hours, but when they reach the
> store staff cannot find the items and we are cancelling 12% of orders. How do you diagnose what is happening in real time,
> which technical and process changes do you propose to stop the bleeding today, and how do you organize the team?"*

### Model answer

In an operational crisis of this size, the first priority is not to find blame or refactor code. It is to **stop the wave
of cancellations within 30 minutes** and protect the customer experience. As Tech Lead I take responsibility towards
operations and act on four fronts.

### 1. Immediate action (0–30 min: stop the cancellations today)

- **Raise the store safety stock:** apply a dynamic visibility threshold. If a store reports 1 or 2 units in SAP, the web
  shows the product as sold out for in-store pickup, and only shows it when `stock >= 3`. Physical retail stock always has
  losses (theft, damaged goods, items wandering the shop in customers' baskets, unprocessed returns) that a margin of 1 or 2
  units does not absorb.
- **Temporarily change the delivery promise:** change "Pickup in 2 hours" to "Pickup today after confirmation by SMS or
  email" in the stores with the highest incident rate, so customers do not travel before staff have confirmed the picking.

### 2. Real-time diagnosis (30–90 min: isolate the root cause)

- **Segment by store and SKU:** check whether the 12% is spread across the whole network (pointing to a technical
  synchronization fault) or concentrated in 4 or 5 stores (pointing to an operational problem with scanning or till
  closing in those stores).
- **Audit the consumer lag and integration times:** review Kafka metrics and the connectors to SAP and the tills to rule out
  delays in ingesting physical sales or internal warehouse movements.
- **Rebuild end-to-end traces:** take 10 cancelled orders and line up their exact timeline (`Redis stock -> SAP stock -> last
  till sale -> web purchase time -> picking time`) to see whether we expose SAP states that are not sellable, such as stock
  *in transit*, *on display* or *pending return*.

### 3. Team organization (a structured war room)

To avoid chaos from the whole team changing production at once, I apply a clear incident protocol:

- **Tech Lead as Incident Commander and buffer for the business:** I shield the team from outside noise and report to the
  Director of Operations every 30 minutes with objective data on progress.
- **Sub-team A (2 engineers, mitigation):** they adjust the safety stock threshold and check in production that the Redis
  projection reflects the change without affecting the central warehouse.
- **Sub-team B (2 engineers, forensics and data):** they analyse the Kafka logs, the mapping of SAP states, and extract the
  10 audit traces.
- **Rest of the team:** continues the planned sprint work without interruptions.

### 4. Closing and post-mortem (from the next day)

- **Blameless post-mortem:** a joint meeting of Technology, Operations and store managers to agree the mapping of SAP
  inventory states.
- **Business circuit breaker (automation of resilience):** an automatic rule in the orchestrator. If a store reports two
  consecutive short picks for the same SKU, the system quarantines that item for click-and-collect at that center until a
  manager verifies the physical count from their PDA. In this repository the same effect is achieved by the quarantine policy
  and the cycle-count request (see the [functional specification](functional-specification.md), section 6.1).

| Phase | Key action | Expected impact |
|---|---|---|
| 0–30 min (containment) | Raise the store safety stock to 3 units. | Immediate stop to sales of phantom or basket stock. |
| 30–90 min (diagnosis) | Trace 10 failed orders and review the lag from tills to SAP to Kafka. | Identify whether the cause is a technical delay or wrong states in SAP. |
| Leadership | Incident Commander role and 30-minute reports to Operations. | Restore business trust and avoid chaotic work under pressure. |
| Post-incident | Automatic circuit breaker per store on consecutive short picks. | Protection of the customer without manual intervention. |
