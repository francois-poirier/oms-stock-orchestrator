[English](../en/sequence-diagrams.md) · **Español** · [Français](../fr/diagrammes-de-sequence.md)

# Diagramas de secuencia — flujos críticos

Cada diagrama muestra las interacciones entre la API, el OMS, PostgreSQL, Kafka y otros sistemas. Las reglas que los sustentan
están en la [especificación funcional](especificacion-funcional.md) y la [especificación técnica](especificacion-tecnica.md).
Los diagramas están escritos en Mermaid y se muestran en GitHub, GitLab y la mayoría de visores de Markdown.

| # | Flujo | Cubre |
|---|---|---|
| 1 | Checkout, pago y picking | SOFT → HARD, outbox, proyección de ATP |
| 2 | Faltante en picking y reasignación | Saga, cuarentena, recuento cíclico |
| 3 | Checkout abandonado | Lote de caducidad con bloqueo de clúster |
| 4 | Pago tardío | Recuperación mediante sourcing o escalación |
| 5 | Envío y tiempo máximo de asignación | FULFILLED, descuento una sola vez, red de seguridad |

---

## 1. Checkout, pago y picking

```mermaid
sequenceDiagram
    autonumber
    actor Customer as Cliente (web o app)
    participant GW as API gateway
    participant Src as Motor de sourcing
    participant OMS as OMS
    participant DB as PostgreSQL
    participant CDC as Debezium
    participant K as Kafka
    participant R as Redis
    participant Pay as Pasarela de pagos
    participant WMS as WMS

    Note over Customer, R: Fase 1 - reserva SOFT en el checkout
    Customer->>GW: POST /api/v1/reservations (SKU, código postal, cantidad)
    GW->>OMS: crear reserva (Idempotency-Key)
    OMS->>Src: mejores centros para SKU y destino
    Src-->>OMS: MADRID-01 en primer lugar
    Note right of OMS: Transacción local
    OMS->>DB: UPDATE inventory_stock con reserved_qty + cantidad WHERE ATP >= cantidad
    DB-->>OMS: una fila actualizada
    OMS->>DB: INSERT stock_reservations (SOFT, caduca en 15 min)
    OMS->>DB: INSERT outbox (StockReserved, AtpChanged)
    OMS->>DB: INSERT resultado de idempotencia, COMMIT
    OMS-->>GW: 201 Created con reservationId y expiresAt
    GW-->>Customer: stock retenido, proceder al pago

    Note over DB, R: Propagación (CQRS)
    DB-->>CDC: filas de outbox confirmadas desde el WAL
    CDC->>K: publicar StockReserved y AtpChanged
    K->>OMS: el listener de proyección consume AtpChanged
    OMS->>R: escribir ATP si la versión es más reciente

    Note over Customer, WMS: Fase 2 - pago y picking
    Customer->>Pay: paga
    Pay->>K: PaymentConfirmed (eventId, orderId)
    K->>OMS: consumir PaymentConfirmed
    Note right of OMS: Transacción local
    OMS->>DB: INSERT processed_events (eventId), comprobación de duplicado
    OMS->>DB: SELECT ... FOR UPDATE de las líneas del checkout
    OMS->>DB: UPDATE líneas SET estado HARD, expires_at NULL
    OMS->>DB: INSERT outbox (ReservationConfirmed, OrderReadyForPicking), COMMIT
    DB-->>CDC: filas confirmadas
    CDC->>K: publicar en oms.order.events
    K->>WMS: orden de picking para MADRID-01
```

## 2. Faltante en picking y reasignación

```mermaid
sequenceDiagram
    autonumber
    participant PDA as Personal de tienda (PDA)
    participant WMS as WMS o adaptador de tienda
    participant K as Kafka
    participant OMS as OMS
    participant DB as PostgreSQL
    participant Src as Motor de sourcing

    PDA->>WMS: faltante del pedido, SKU, MADRID-01, 1 unidad no encontrada
    WMS->>K: ShortPickReported (eventId, orderId, SKU, centerId)
    K->>OMS: consumir (topics de reintento ante fallos transitorios)

    Note right of OMS: Transacción A - compensar el centro fallido
    OMS->>DB: INSERT processed_events, comprobación de duplicado
    OMS->>DB: bloquear las líneas del pedido para este SKU en MADRID-01
    OMS->>DB: línea HARD a CANCELLED_SHORT_PICK
    OMS->>DB: cuarentena según la política, liberar unidades reservadas
    OMS->>DB: INSERT fulfillment_sagas (RESOURCING), el identificador del evento es el de la saga
    OMS->>DB: INSERT outbox (StockReleased, AtpChanged, CycleCountRequested), COMMIT

    Note over OMS, Src: Fuera de cualquier transacción
    OMS->>Src: candidatos para el SKU, excluyendo MADRID-01
    alt El sourcing responde con un centro
        Src-->>OMS: ALMACEN-CENTRAL

        Note right of OMS: Transacción B - reemplazo
        OMS->>DB: bloquear la saga, sigue en RESOURCING
        OMS->>DB: reservar en ALMACEN-CENTRAL, actualización atómica
        OMS->>DB: INSERT nueva línea HARD vinculada a la línea fallida
        OMS->>DB: saga a REASSIGNED, INSERT outbox (OrderReassigned, AtpChanged), COMMIT
        DB-->>K: vía CDC, OrderReassigned a oms.order.events
        K->>WMS: nueva orden de picking en ALMACEN-CENTRAL
    else El sourcing no responde
        Src-->>OMS: no disponible
        OMS->>DB: contador de intentos +1, la saga sigue en RESOURCING
        Note over OMS: la reentrega o el trabajo de reanudación lo reintentan
    else Ningún centro tiene stock
        Src-->>OMS: lista vacía
        OMS->>DB: saga a FAILED, INSERT outbox (FulfillmentException NO_ALTERNATIVE_CENTER)
        DB-->>K: vía CDC, excepción para gestión manual o cancelación
    end
```

## 3. Checkout abandonado

```mermaid
sequenceDiagram
    autonumber
    participant Job as Trabajo de caducidad (cada 30 s)
    participant Lock as Tabla de ShedLock
    participant DB as PostgreSQL
    participant CDC as Debezium
    participant K as Kafka
    participant R as Redis

    Job->>Lock: adquirir releaseExpiredSoftReservations
    Lock-->>Job: adquirido (los demás pods omiten esta ejecución)
    Job->>DB: SELECT líneas SOFT con expires_at anterior a ahora, LIMIT 500
    DB-->>Job: 45 checkouts

    loop cada checkout, en su propia transacción
        Job->>DB: bloquear las líneas del checkout
        Job->>DB: volver a comprobar SOFT y plazo bajo el bloqueo
        Job->>DB: líneas a EXPIRED, reserved_qty - cantidad
        Job->>DB: INSERT outbox (StockReleased, AtpChanged), COMMIT
    end

    DB-->>CDC: filas confirmadas
    CDC->>K: StockReleased y AtpChanged
    K->>R: el listener de proyección escribe el ATP recuperado
```

## 4. Pago tardío

```mermaid
sequenceDiagram
    autonumber
    participant Pay as Pasarela de pagos
    participant K as Kafka
    participant OMS as OMS
    participant DB as PostgreSQL
    participant Src as Motor de sourcing

    Note over Pay, DB: El checkout caducó hace 16 minutos
    Pay->>K: PaymentConfirmed (orderId, paymentId)
    K->>OMS: consumir

    alt El checkout está en SOFT o HARD (el pago llega a tiempo)
        OMS->>DB: confirmar como en el diagrama 1
    else Todas las líneas están EXPIRED (pago tardío)
        Note right of OMS: Transacción 1
        OMS->>DB: registrar evento, bloquear líneas
        OMS->>DB: INSERT late_payment_sagas (RESERVING)
        OMS->>DB: COMMIT
        OMS->>Src: candidatos, empezando por el centro original
        Note right of OMS: Transacción 2
        OMS->>DB: bloquear saga, reservar cada línea en el centro elegido
        OMS->>DB: insertar líneas HARD vinculadas a las caducadas
        OMS->>DB: saga a RESERVED, INSERT outbox (ReservationConfirmed, OrderReadyForPicking), COMMIT
    else Todas las líneas están CANCELLED
        OMS->>DB: INSERT outbox (FulfillmentException LATE_PAYMENT)
        Note over OMS: no se reserva nada; alguien decide el reembolso
    end

    alt Ningún centro tiene stock
        OMS->>DB: saga a FAILED, INSERT outbox (FulfillmentException LATE_PAYMENT_OOS)
        Note over OMS: flujo de reembolso o reserva pendiente
    end
```

## 5. Envío y tiempo máximo de asignación

```mermaid
sequenceDiagram
    autonumber
    participant WMS as WMS o tienda
    participant ERP as Feed de inventario del ERP
    participant K as Kafka
    participant OMS as OMS
    participant DB as PostgreSQL
    participant Job as Trabajo de tiempo máximo (cada hora)

    par Envío notificado
        WMS->>K: ShipmentConfirmed (orderId, SKU, cantidad, sourceVersion 2)
        K->>OMS: consumir
        OMS->>DB: bloquear líneas, línea HARD a FULFILLED
        OMS->>DB: UPDATE reserved_qty - cant, physical_qty - cant solo si la versión guardada es anterior a 2
        OMS->>DB: INSERT outbox (ReservationFulfilled, AtpChanged), COMMIT
    and Instantánea de stock del ERP
        ERP->>K: PhysicalStockUpdated (physical, sourceVersion 2)
        K->>OMS: consumir
        OMS->>DB: UPDATE physical_qty solo si la versión guardada es anterior a 2
        Note over OMS, DB: llegue primero lo que llegue, las unidades se descuentan una vez
    end

    Note over Job, DB: Red de seguridad, para envíos que nunca llegan
    Job->>DB: SELECT líneas HARD sin actualizar durante 14 días
    loop cada checkout
        Job->>DB: líneas a ALLOCATION_TIMED_OUT, liberar unidades reservadas
        Job->>DB: INSERT outbox (StockReleased ALLOCATION_TIMEOUT, FulfillmentException ALLOCATION_TIMEOUT)
    end
```
