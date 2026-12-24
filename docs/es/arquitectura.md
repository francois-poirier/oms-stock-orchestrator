[English](../en/architecture.md) · **Español** · [Français](../fr/architecture.md)

# Arquitectura — Orquestador de Stock y Reservas OMS

Este documento explica la estructura del sistema y por qué está construido así. El comportamiento que debe cumplir está en la
[especificación funcional](especificacion-funcional.md); las reglas detalladas, en la [especificación técnica](especificacion-tecnica.md).

## 1. Registros de decisiones de arquitectura (ADR)

### ADR-1 Arquitectura hexagonal, verificada con pruebas

- **Estructura:** `oms-domain`, `oms-application`, `oms-infrastructure`, `oms-bootstrap`, con dependencias hacia dentro.
- **Por qué:** las invariantes (ATP, transiciones de estado, decisiones de las sagas) siguen siendo Java puro. Se prueban
  sin Spring, y el framework puede cambiar sin tocarlas.
- **Verificación:** `HexagonalArchitectureTest` (ArchUnit) se ejecuta en cada build. Una regla que no inspecciona ninguna clase también falla.

### ADR-2 Java 25 e hilos virtuales

- **Por qué:** los picos del checkout generan muchas llamadas bloqueantes (PostgreSQL, Redis, sourcing). Los hilos virtuales
  evitan el agotamiento de hilos de plataforma sin programación reactiva en el código transaccional.
- **Límite:** los hilos virtuales no añaden capacidad de base de datos ni aguas abajo. Pools, timeouts y bulkheads siguen siendo explícitos.

### ADR-3 Starters de Spring Boot 4.2 y nulabilidad con JSpecify

- **Por qué:** los starters específicos mantienen el classpath pequeño. Los paquetes `@NullMarked` de JSpecify, comprobados por
  NullAway en la compilación, hacen que la nulabilidad forme parte del contrato entre capas.

### ADR-4 SQL condicional en lugar de bloqueos distribuidos

- **Por qué:** una invariante de stock es una única sentencia `UPDATE ... WHERE disponible >= cantidad`. La base de datos
  serializa a los escritores que compiten por la fila, y no hay ningún servicio de bloqueo que falle o se convierta en cuello de botella.
- **Consecuencia:** el estado de la fila de stock es la única autoridad. Redis y Kafka nunca deciden una asignación.

### ADR-5 Outbox transaccional con Debezium CDC

- **Por qué:** escribir en la base de datos y publicar en Kafka en dos pasos puede perder o inventar eventos (el problema de la
  doble escritura). Los eventos se escriben dentro de la transacción de negocio y se publican desde el registro de transacciones.
- **Protección:** el puerto de outbox exige transacción `MANDATORY`, y una regla de ArchUnit prohíbe los productores directos de Kafka.

### ADR-6 JDBC simple en lugar de JPA

- **Por qué:** el diseño depende de sentencias condicionales, cláusulas `RETURNING` y orden de `FOR UPDATE`. En SQL son más
  claras y predecibles que a través de un mapeador de objetos que las oculta.
- **Compromiso:** el código de mapeo se escribe a mano. Lo cubren las pruebas de integración.

### ADR-7 Transiciones como código, no un framework de máquinas de estados

- **Por qué:** el modelo tiene siete estados y una tabla de transiciones fija. Un `switch` en `ReservationStatus` se prueba de
  forma exhaustiva y no necesita framework.
- **Descartado:** Spring State Machine, que proponía el diseño anterior; añade persistencia y configuración sin beneficio aquí.

### ADR-8 Reintentos no bloqueantes y topics de mensajes fallidos

- **Por qué:** un evento que falla no debe bloquear su partición. Los reintentos pasan a topics de reintento con backoff; los
  eventos agotados o no válidos van a un topic de mensajes fallidos con la excepción registrada.

### ADR-9 Sagas para trabajo que abarca varias transacciones

- **Por qué:** un faltante en picking o un pago tardío necesitan una llamada remota de sourcing entre sus escrituras de base
  de datos. Mantener una transacción abierta durante esa llamada retendría bloqueos de fila durante la latencia de red.
- **Forma:** cada saga es una fila persistida con estados explícitos. Un evento reentregado o un trabajo de recuperación la reanudan.

### ADR-10 Separar la proyección de disponibilidad de la autoridad

- **Por qué:** la disponibilidad se lee mucho más de lo que se escribe. Un hash de Redis por SKU, versionado, responde las
  consultas en un solo viaje y puede descartarse y reconstruirse desde la base de datos.
- **Regla:** una entrada de la proyección solo se escribe si su versión no es anterior a la almacenada.

## 2. Vista de contexto (C1)

![Contexto](../C1_Context.svg)

```mermaid
flowchart TB
    Customer["Cliente<br/>(web o app)"]
    Associate["Personal de tienda<br/>(PDA, TPV)"]
    Gateway["API gateway / BFF"]
    OMS["Orquestador de Stock y Reservas OMS"]
    ERP["ERP / SAP<br/>stock físico maestro"]
    Payments["Pasarela de pagos"]
    WMS["Sistemas WMS y de tienda<br/>picking, envíos"]

    Customer -->|disponibilidad, checkout| Gateway
    Associate -->|disponibilidad, picking| Gateway
    Gateway -->|REST| OMS
    Payments -->|PaymentConfirmed, PaymentRejected| OMS
    WMS -->|ShortPickReported, ShipmentConfirmed| OMS
    ERP -->|PhysicalStockUpdated, InventoryAdjusted| OMS
    OMS -->|eventos| WMS
```

El OMS no se integra directamente con SAP. Los eventos de inventario llegan por un topic que es responsabilidad del equipo de integración del ERP.

## 3. Vista de contenedores (C2)

![Contenedores](../C2_Containers.svg)

```mermaid
flowchart TB
    Gateway["API gateway"]
    Kafka[("Apache Kafka")]
    Sourcing["Motor de sourcing"]
    Redis[("Redis<br/>proyección de ATP")]
    DB[("PostgreSQL<br/>stock, reservas, outbox, sagas")]
    Debezium["Conector Debezium<br/>Kafka Connect"]

    subgraph OMS ["Aplicación OMS (un despliegue de Spring Boot)"]
        API["API REST<br/>reservas, disponibilidad"]
        Consumers["Consumidores de eventos<br/>pagos, cumplimiento, inventario"]
        Core["Casos de uso<br/>reservas, sagas, proyección"]
        Jobs["Trabajos programados<br/>ShedLock"]
    end

    Gateway --> API
    API --> Core
    Consumers --> Core
    Jobs --> Core
    Core -->|SQL condicional en transacciones cortas| DB
    Core -->|HTTP con timeouts| Sourcing
    Core -->|escrituras versionadas| Redis
    API -->|lecturas| Redis
    DB -->|WAL, filas de outbox confirmadas| Debezium
    Debezium --> Kafka
    Kafka --> Consumers
```

Dos diferencias respecto al diseño anterior:

- No hay una aplicación de Kafka Streams aparte. La proyección de ATP la actualiza un listener dentro del OMS, a partir de los
  eventos `AtpChanged` que el propio OMS escribe. Así, la lógica de versiones de la proyección queda en un único lugar.
- La disponibilidad la sirve el mismo despliegue que el resto de la API. En el diseño inicial era reactiva (WebFlux). Ver ADR-2
  para el motivo de elegir E/S bloqueante sobre hilos virtuales.

El adaptador de anticorrupción para sistemas legados, SAP y WMS del primer diseño no forma parte de este repositorio. Los contratos
de esos sistemas se definen en `contracts/` y deben implementarlos los equipos de integración que los poseen.

## 4. Vista de componentes (C3)

```mermaid
flowchart TB
    subgraph Inbound ["Adaptadores de entrada"]
        Rest["ReservationController<br/>AvailabilityController"]
        Listeners["Listeners de Kafka<br/>pagos, cumplimiento, inventario, ATP"]
        Scheduler["MaintenanceJobs"]
    end

    subgraph Core ["Servicios de aplicación"]
        Create["CreateReservationService"]
        Lifecycle["ReservationLifecycleService<br/>confirmar, rechazar, cancelar, caducar, dar por vencido"]
        Shipments["ShipmentService"]
        ShortPick["ShortPickService"]
        Late["LatePaymentService"]
        Inventory["InventoryService"]
        Availability["AvailabilityService"]
    end

    subgraph Outbound ["Adaptadores de salida"]
        Tx["TransactionAdapter"]
        Stock["JdbcInventoryAdapter<br/>sentencias condicionales"]
        Repo["JdbcReservationRepository"]
        Sagas["JdbcSagaRepository<br/>JdbcLatePaymentSagaRepository"]
        Outbox["JdbcOutboxAdapter<br/>transacción MANDATORY"]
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

Cada servicio recibe sus puertos de salida por el constructor. Nada de este diagrama depende de una clase de servicio de la capa
de infraestructura (lo verifica ArchUnit).

## 5. Vista de código (C4 nivel 4)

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

## 6. Decisión sobre la cuarentena

La cuarentena por faltante es una política, no una constante. La sentencia de stock recibe el umbral por debajo del cual se
bloquea todo el saldo, y lo calcula en la misma actualización de la fila:

```text
vendible después = física - reservada + cantidad fallida - cuarentena - stock de seguridad - unidades que faltan
bloquear el saldo cuando vendible después <= blockAtOrBelow
```

`BLOCK_ALL` pasa un valor que siempre bloquea, `MISSING_UNITS` uno que nunca bloquea, y `BY_REMAINING_STOCK` usa el umbral
configurado (2). `QuarantineIT` comprueba cada caso contra PostgreSQL.

## 7. Reglas de dependencia de los módulos

| Desde | Puede depender de |
|---|---|
| `oms-domain` | biblioteca estándar de Java y JSpecify |
| `oms-application` | `oms-domain`, biblioteca estándar de Java, JSpecify |
| `oms-infrastructure` | `oms-application`, Spring, JDBC, Kafka, Redis, Resilience4j, Micrometer |
| `oms-bootstrap` | `oms-infrastructure` y todo lo que necesite en tiempo de ejecución |

Los paquetes dentro de `oms-infrastructure` no dependen unos de otros (`persistence`, `redis`, `sourcing`, `messaging`, `web`,
`scheduling`, `observability`), salvo a través de utilidades compartidas dentro del mismo adaptador.

## 8. Fuentes de los diagramas

- El modelo de Structurizr en [`docs/oms-stock-orchestrator.dsl`](../oms-stock-orchestrator.dsl) y las exportaciones SVG de `docs/`
  describen el **primer** diseño (Kafka Streams, WebFlux, Oracle, etiquetas en español). Se conservan como referencia y deben
  regenerarse a partir del modelo de este documento antes de usarse en una revisión.
- Los diagramas Mermaid de esta página describen la implementación actual.
