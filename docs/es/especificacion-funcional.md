[English](../en/functional-specification.md) · **Español** · [Français](../fr/specification-fonctionnelle.md)

# Especificación funcional — Orquestador de Stock y Reservas OMS

| | |
|---|---|
| Versión | 1.1 (alineada con la implementación; el borrador 1.0 está en el historial de git) |
| Audiencia | Product owners, analistas de negocio, arquitectos, desarrolladores, QA, operaciones |
| Documentos relacionados | [Especificación técnica](especificacion-tecnica.md) · [Arquitectura](arquitectura.md) · [Diagramas de secuencia](diagramas-de-secuencia.md) |

## 1. Propósito

El Orquestador de Stock y Reservas OMS ofrece disponibilidad de stock en tiempo real, evita las ventas por encima del
stock real, retiene stock durante el checkout y coordina el cumplimiento de pedidos entre tiendas y almacenes. Es el
servicio de referencia para el estado de las reservas. Publica eventos de stock y de pedidos para los sistemas
posteriores.

### 1.1 Objetivos

- Exponer el Available-to-Promise (ATP) real a los canales digitales y de tienda.
- Evitar vender más stock del disponible bajo alta concurrencia.
- Retener stock temporalmente durante el checkout.
- Convertir una retención temporal en definitiva tras el pago.
- Liberar automáticamente las retenciones abandonadas o caducadas.
- Recuperarse de discrepancias físicas de stock reasignando el pedido a otro centro.
- Mantener sincronizados Web, App, TPV, WMS y ERP mediante eventos.
- Conservar una trazabilidad completa de cada cambio de reserva y de stock.

### 1.2 Alcance

**Dentro del alcance:** consultas de ATP por SKU y centro de cumplimiento; selección de un centro elegible; reservas
SOFT y su confirmación como HARD; caducidad, cancelación y envío; procesamiento de eventos de pago; faltantes en
picking (short pick); cuarentena de stock no fiable; reasignación de centro (re-sourcing); publicación de eventos mediante
un outbox transaccional; consumo idempotente; gestión de mensajes fallidos (dead letters).

**Fuera del alcance:** autorización y cobro del pago; ejecución del picking; gestión del inventario físico dentro del ERP o
del WMS; autenticación de clientes; precios, promociones e impuestos; planificación de envíos y última milla; interfaz
de usuario del checkout; contabilización financiera en el ERP.

### 1.3 Actores y sistemas externos

| Actor o sistema | Responsabilidad |
|---|---|
| Cliente | Consulta disponibilidad e inicia el checkout por Web o App. |
| Personal de tienda | Consulta stock, vende en TPV y hace picking con PDA. |
| API gateway / BFF | Autentica, limita la tasa de peticiones y enruta las peticiones síncronas. |
| Motor de sourcing | Elige el mejor centro de cumplimiento elegible. |
| Pasarela de pagos | Autoriza los pagos y publica su resultado. |
| Sistemas WMS y de tienda | Ejecutan el picking e informan de faltantes y envíos. |
| ERP (SAP) | Mantiene el stock físico maestro y los ajustes de inventario. |
| Kafka | Transporta los eventos de inventario, reservas, pagos y cumplimiento. |
| Redis | Sirve proyecciones de ATP de baja latencia. |
| PostgreSQL | Almacena stock, reservas, registros de outbox, claves de deduplicación y sagas. |

## 2. Conceptos básicos

**Stock físico** es la cantidad registrada para un SKU en un centro.

**Available-to-Promise (ATP)** es lo que se puede vender, salvo que aplique una política más específica:

```text
ATP = cantidad física - cantidad reservada - cantidad en cuarentena - stock de seguridad     (nunca negativo)
```

Una reserva se acepta solo si PostgreSQL confirma ATP suficiente. Redis es un modelo de lectura y nunca decide una reserva.

**Reserva.** Un checkout (carrito o pedido) puede contener varias líneas de SKU. Cada línea es una fila de reserva en un
centro. Todas las líneas de un checkout comparten un **grupo de reserva**, identificado por el `reservationId` que expone
la API. Cada línea tiene además su propio `lineId`.

**Estados de la reserva**

| Estado | Significado |
|---|---|
| SOFT | Retención temporal del checkout, con fecha de caducidad. |
| HARD | Confirmada tras el pago. Retiene stock hasta el envío, la cancelación o el tiempo máximo de asignación. |
| EXPIRED | Retención SOFT liberada tras su TTL. |
| CANCELLED | Cancelada antes del cumplimiento (por petición o por rechazo del pago). |
| CANCELLED_SHORT_PICK | Línea HARD invalidada porque el artículo no se encontró en su centro. |
| FULFILLED | La mercancía salió del centro; la retención se consumió con el envío. |
| ALLOCATION_TIMED_OUT | Línea HARD sin envío notificado dentro del TTL de asignación, liberada por la red de seguridad. |

Transiciones:

```text
SOFT -> HARD | EXPIRED | CANCELLED
HARD -> FULFILLED | CANCELLED | CANCELLED_SHORT_PICK | ALLOCATION_TIMED_OUT
CANCELLED_SHORT_PICK -> (una nueva línea HARD en otro centro)
```

Los estados terminales nunca vuelven a un estado activo. La reasignación crea una línea nueva; nunca reactiva la fallida.

## 3. Reglas de negocio

| ID | Regla |
|---|---|
| BR-001 | PostgreSQL es la autoridad para aceptar reservas. |
| BR-002 | El ATP de Redis es un modelo de lectura con consistencia eventual. |
| BR-003 | El stock reservado nunca se vuelve negativo. |
| BR-004 | Una reserva correcta tiene su evento de outbox confirmado. |
| BR-005 | Una reserva liberada devuelve exactamente la cantidad asignada. |
| BR-006 | Las reservas SOFT caducan por su TTL. Las HARD no caducan, salvo por el tiempo máximo de asignación (BR-016). |
| BR-007 | Una reserva HARD no tiene fecha de caducidad del checkout. Termina con un envío, una cancelación, un faltante o el tiempo máximo de asignación. |
| BR-008 | Los estados terminales son inmutables. |
| BR-009 | Un centro fallido queda excluido de la reasignación inmediata. |
| BR-010 | El stock en cuarentena no forma parte del ATP. |
| BR-011 | Los comandos o eventos duplicados nunca duplican un cambio de inventario. |
| BR-012 | La hora de la base de datos es la referencia para la caducidad. |
| BR-013 | Cada cambio de stock es atribuible a un comando, un evento, una reserva o una reconciliación. |
| BR-014 | El SKU, el centro y la cantidad de una línea no cambian tras su creación. |
| BR-015 | Ninguna proyección asíncrona sobrescribe una versión de inventario autoritativa más reciente. |
| BR-016 | Una reserva confirmada que nunca se notifica como enviada se libera tras el TTL de asignación (14 días por defecto) y se escala. |
| BR-017 | Un pago nunca reactiva un checkout cancelado; el pago se escala para decidir. |
| BR-018 | Un envío reduce el stock reservado y el físico a la vez, una sola vez por salida de mercancía. |

## 4. Requisitos funcionales

Los identificadores de requisito son estables. Los requisitos modificados durante la implementación se marcan *(revisado)*;
los nuevos, *(nuevo)*.

### 4.1 Disponibilidad

- **FR-AVL-001** El sistema devuelve el ATP de un SKU en uno o varios centros elegibles.
- **FR-AVL-002** La disponibilidad admite un código postal de destino, que ordena los centros por proximidad.
- **FR-AVL-003** Las respuestas incluyen la fecha de la proyección (`asOf`).
- **FR-AVL-004** La API de lectura solo considera vendible el stock no puesto en cuarentena.
- **FR-AVL-005** Una proyección obsoleta o no disponible nunca autoriza una reserva.
- **FR-AVL-006** Las proyecciones pueden reconstruirse a partir del stock autoritativo.
- **FR-AVL-007** *(nuevo)* Si un SKU existe pero su proyección no tiene datos, la API responde "no disponible temporalmente" (503); no responde "SKU desconocido" ni "agotado".

### 4.2 Sourcing

- **FR-SRC-001** El orquestador pide el mejor centro para el SKU, la cantidad y el destino.
- **FR-SRC-002** El sourcing considera la elegibilidad del stock, el estado del centro, la capacidad de cumplimiento y los centros excluidos.
- **FR-SRC-003** La reasignación excluye el centro donde se produjo el faltante.
- **FR-SRC-004** Si el centro elegido pierde su stock antes de la reserva, puede probarse otro centro elegible.
- **FR-SRC-005** Si ningún centro puede atender la petición, el resultado es una respuesta explícita de agotado.

### 4.3 Reserva temporal (checkout)

- **FR-RSV-001** Una petición de reserva contiene como mínimo el SKU, la cantidad, la referencia de carrito o pedido y el destino.
- **FR-RSV-002** Una reserva solo tiene éxito si una sentencia atómica de base de datos confirma ATP suficiente.
- **FR-RSV-003** Un checkout correcto crea líneas SOFT.
- **FR-RSV-004** Una línea SOFT tiene un TTL configurable, de 15 minutos por defecto.
- **FR-RSV-005** La respuesta contiene el identificador de reserva, el centro, el estado, las líneas y la fecha de caducidad.
- **FR-RSV-006** Cada reserva y sus eventos de outbox se confirman en una sola transacción.
- **FR-RSV-007** Las peticiones concurrentes nunca reducen el stock disponible por debajo de cero.
- **FR-RSV-008** Las peticiones repetidas con la misma clave de idempotencia nunca asignan stock dos veces.
- **FR-RSV-009** Las cantidades cero o negativas se rechazan.
- **FR-RSV-010** *(revisado)* Un checkout de varias líneas es todo o nada y se asigna a un único centro. No se admite la asignación parcial.

### 4.4 Confirmación de pago

- **FR-PAY-001** El sistema consume eventos `PaymentConfirmed`.
- **FR-PAY-002** Cada evento surte efecto una sola vez, aunque se entregue varias veces.
- **FR-PAY-003** Una confirmación válida pasa a HARD las líneas SOFT activas del checkout.
- **FR-PAY-004** La confirmación elimina la fecha de caducidad.
- **FR-PAY-005** El cambio de estado y el evento `OrderReadyForPicking` se confirman en una transacción.
- **FR-PAY-006** Confirmar un pedido que ya es HARD (o que ya tuvo faltante o envío) es un éxito idempotente.
- **FR-PAY-007** *(revisado)* Un pago recibido después de la caducidad no reserva stock en silencio; inicia la recuperación de pago tardío (FR-PAY-008).
- **FR-PAY-008** *(revisado)* Recuperación de pago tardío: si el checkout caducó, se vuelve a reservar el stock, primero en el centro original y después en otro centro que proponga el sourcing. Si ya no hay stock, el pedido se escala con el motivo `LATE_PAYMENT_OOS` para un reembolso o una reserva pendiente. La recuperación se reintenta hasta tener éxito o agotar sus intentos.
- **FR-PAY-009** Un evento `PaymentRejected` libera las líneas SOFT activas.
- **FR-PAY-010** *(nuevo)* Un pago de un checkout cancelado se escala con el motivo `LATE_PAYMENT` y nunca reserva stock (BR-017).

### 4.5 Caducidad y liberación

- **FR-EXP-001** Se identifican las líneas SOFT cuya fecha de caducidad es anterior a la hora de la base de datos.
- **FR-EXP-002** Solo una instancia del planificador ejecuta un lote de caducidad a la vez.
- **FR-EXP-003** Los lotes están acotados, con 500 líneas por defecto.
- **FR-EXP-004** La caducidad cambia la línea a EXPIRED, reduce el stock reservado y escribe `StockReleased`, en una transacción.
- **FR-EXP-005** Reprocesar una línea caducada nunca libera stock dos veces.
- **FR-EXP-006** El planificador se ejecuta cada 30 segundos por defecto.
- **FR-EXP-007** La caducidad es segura con varias instancias de la aplicación.
- **FR-EXP-008** Un checkout fallido no bloquea a los demás del lote.

### 4.6 Faltante en picking y reasignación

- **FR-SPK-001** El sistema consume eventos `ShortPickReported`.
- **FR-SPK-002** El evento identifica el pedido, el SKU, la cantidad que falta, el centro fallido y el identificador del evento.
- **FR-SPK-003** Los eventos de faltante duplicados nunca provocan una segunda compensación ni una segunda reasignación.
- **FR-SPK-004** La línea fallida pasa a CANCELLED_SHORT_PICK.
- **FR-SPK-005** *(revisado)* El stock se pone en cuarentena según la política de cuarentena (sección 6.1). Por defecto solo las unidades que faltan salen del ATP, y se bloquea todo el saldo cuando quedaría poco stock.
- **FR-SPK-006** Por cada faltante se pide un recuento cíclico al centro (`CycleCountRequested`). *(nuevo)*
- **FR-SPK-007** El sistema pide un centro alternativo que excluya al fallido.
- **FR-SPK-008** La nueva línea HARD de reemplazo se crea con una actualización atómica de stock.
- **FR-SPK-009** Una reasignación correcta publica `OrderReassigned`.
- **FR-SPK-010** El reemplazo conserva la relación con el pedido original y con la línea fallida.
- **FR-SPK-011** Si la reasignación falla, el pedido se escala con `FulfillmentException`. Antes se reintentan las caídas del sourcing hasta el número de intentos configurado.
- **FR-SPK-012** La reasignación nunca se notifica antes de que el reemplazo se confirme.

### 4.7 Cancelación

- **FR-CAN-001** Los sistemas autorizados pueden cancelar una reserva.
- **FR-CAN-002** Cancelar una reserva activa libera su stock exactamente una vez.
- **FR-CAN-003** La cancelación y su evento `StockReleased` son atómicos.
- **FR-CAN-004** Cancelar una reserva terminal es idempotente.
- **FR-CAN-005** Cancelar una reserva liberada o enviada no modifica el stock.

### 4.8 Envío y tiempo máximo de asignación *(nuevo)*

- **FR-SHP-001** El sistema consume eventos `ShipmentConfirmed` del dominio de cumplimiento.
- **FR-SHP-002** Un envío pasa la línea HARD correspondiente a FULFILLED y saca sus unidades del stock reservado y del físico en una sola sentencia, de modo que el ATP no cambia (BR-018).
- **FR-SHP-003** La cantidad enviada debe coincidir con la reservada. Cualquier otra cantidad es un error y va a la cola de mensajes fallidos.
- **FR-SHP-004** Un envío notificado dos veces no tiene más efecto.
- **FR-SHP-005** Una línea HARD sin envío tras el TTL de asignación (14 días por defecto) pasa a ALLOCATION_TIMED_OUT, libera su stock y se escala con el motivo `ALLOCATION_TIMEOUT`.

### 4.9 Actualizaciones de inventario

- **FR-INV-001** El sistema consume eventos de stock físico y de ajustes de fuentes de confianza.
- **FR-INV-002** Las actualizaciones conservan las cantidades reservadas, salvo que una corrección indique lo contrario.
- **FR-INV-003** Cada actualización recalcula el ATP y publica `AtpChanged`.
- **FR-INV-004** Los eventos desordenados se detectan con la versión de origen (`sourceVersion`). Una versión anterior se ignora.
- **FR-INV-005** El stock en cuarentena sigue sin ser vendible hasta que un ajuste autorizado lo libere.
- **FR-INV-006** El stock físico negativo puede registrarse para conciliación; el ATP vendible nunca es negativo.

### 4.10 Procesamiento de eventos

- **FR-EVT-001** Cada evento consumido lleva un `eventId` globalmente único.
- **FR-EVT-002** Los identificadores de eventos procesados se guardan con una restricción de unicidad.
- **FR-EVT-003** Un evento y sus cambios de negocio se tratan en una misma transacción local.
- **FR-EVT-004** Los fallos reintentables usan topics de reintento no bloqueantes, con backoff exponencial y jitter.
- **FR-EVT-005** Los eventos agotados o no válidos van a un topic de mensajes fallidos.
- **FR-EVT-006** Los operadores pueden inspeccionar y reproducir los mensajes fallidos.
- **FR-EVT-007** Los eventos de un mismo agregado usan una clave de partición estable.
- **FR-EVT-008** Los consumidores toleran la entrega duplicada.
- **FR-EVT-009** Los esquemas de eventos están versionados y son compatibles hacia atrás (ver la sección 8.4 de la especificación técnica).

## 5. Casos de uso

**UC-01 Consultar disponibilidad.** Precondición: SKU y destino válidos. Flujo principal: la API valida la petición, el
sistema lee la proyección de ATP, aplica la elegibilidad de centro y de cumplimiento, y devuelve la cantidad disponible y
las opciones. Alternativas: SKU desconocido → no encontrado; proyección no disponible → 503 controlado, nunca una
disponibilidad inventada.

**UC-02 Crear una reserva SOFT.** Flujo principal: el cliente inicia el checkout; el orquestador pide al sourcing el mejor
centro; PostgreSQL incrementa condicionalmente el stock reservado de cada línea; se insertan líneas SOFT con TTL junto con
sus eventos `StockReserved` y `AtpChanged`; la transacción se confirma; la API responde; CDC publica los eventos y se
actualiza la proyección de ATP. Fallos: una actualización condicional sin filas → 409 y no queda nada; una transacción fallida no
deja ni reserva ni evento; una publicación retrasada nunca afecta a la base de datos autoritativa.

**UC-03 Confirmar el pago.** El consumidor registra el identificador del evento, las líneas SOFT pasan a HARD, se elimina la
caducidad y `ReservationConfirmed` y `OrderReadyForPicking` se escriben en el outbox en la misma transacción. Si el checkout
ya había caducado, se aplica UC-06.

**UC-04 Caducar un checkout abandonado.** Una instancia del planificador mantiene el bloqueo del clúster, selecciona un
lote acotado de líneas SOFT vencidas y libera cada checkout en su propia transacción, tras volver a comprobar su estado.

**UC-05 Recuperarse de un faltante.** WMS publica `ShortPickReported`. El consumidor deduplica el evento, cancela la línea
fallida, pone el stock en cuarentena según la política, pide un recuento cíclico, pide al sourcing otro centro (excluyendo
todos los centros fallidos), crea una nueva línea HARD y publica `OrderReassigned`. Si no existe reemplazo, se publica una
`FulfillmentException` para cancelar o gestionar manualmente.

**UC-06 Recuperar un pago tardío.** Llega un pago de un checkout cuyas líneas caducaron. El sistema intenta reservar de
nuevo los mismos SKU en el centro original y, después, en otros centros que proponga el sourcing. El resultado es una línea
HARD y un `OrderReadyForPicking`, o una escalación `LATE_PAYMENT_OOS` si no queda stock. Un checkout cancelado se escala, nunca
se reactiva (BR-017).

**UC-07 Enviar un pedido.** El sistema de cumplimiento notifica `ShipmentConfirmed`. La línea HARD pasa a FULFILLED y sus
unidades salen juntas del stock reservado y del físico (FR-SHP-002).

**UC-08 Liberar una asignación sin envío.** Una red de seguridad programada busca líneas HARD más antiguas que el TTL de
asignación, las libera y publica `FulfillmentException` con el motivo `ALLOCATION_TIMEOUT` para que alguien revise el pedido.

## 6. Políticas

### 6.1 Cuarentena por faltante

`oms.reservation.quarantine-policy` admite tres valores:

| Política | Comportamiento | Cuándo usarla |
|---|---|---|
| `BLOCK_ALL` | Todo el saldo SKU-centro no es vendible hasta que una corrección lo libere. | Stock poco fiable, como un lote perdido. |
| `MISSING_UNITS` | Solo las unidades que faltan salen del ATP. | Periodos de alta demanda, cuando el stock disponible es valioso. |
| `BY_REMAINING_STOCK` *(por defecto)* | Solo las unidades que faltan salen del ATP, salvo que queden como máximo `quarantine-threshold` (2) unidades vendibles; entonces se bloquea todo el saldo. | Saldos intermedios. |

Cada faltante pide además un recuento cíclico, para comprobar la discrepancia en el estante.

### 6.2 Tiempo máximo de asignación

El TTL de asignación (`oms.reservation.hard-allocation-ttl`, 14 días por defecto) debe ser mayor que el plazo de entrega
real más largo. Un valor menor puede liberar stock de un pedido que todavía se está preparando.

## 7. Interfaces externas

### 7.1 API REST

Todas las peticiones necesitan un token de portador. Las escrituras necesitan los ámbitos `reservations:write` (crear) o
`reservations:cancel` (cancelar). Las peticiones que cambian stock requieren la cabecera `Idempotency-Key`. Cada respuesta
incluye `X-Correlation-Id`.

**Crear una reserva** — `POST /api/v1/reservations`

```json
{
  "cartId": "cart-123",
  "orderId": "order-456",
  "items": [{ "sku": "SKU-001", "quantity": 1 }],
  "destination": { "country": "ES", "postalCode": "28001" }
}
```

Respuesta `201 Created` (o `200 OK` para una petición repetida con la misma clave y el mismo contenido):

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

**Otros endpoints**

| Método y ruta | Finalidad |
|---|---|
| `GET /api/v1/reservations/{reservationId}` | Estado, centro, líneas y fechas. |
| `POST /api/v1/reservations/{reservationId}/cancel` | Cancela las líneas activas. Idempotente. |
| `GET /api/v1/availability?sku=&quantity=&postalCode=` | ATP por centro, ordenado por proximidad. Consistencia eventual. |
| `GET /actuator/health/readiness` | Disponibilidad para recibir tráfico. No requiere token. |

**Respuesta de disponibilidad**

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

### 7.2 Códigos de estado HTTP

| Situación | Estado |
|---|---|
| Reserva creada | 201 |
| Petición repetida con la misma clave y contenido | 200 |
| Petición no válida | 400 |
| Token ausente o no válido | 401 |
| Token sin el ámbito necesario | 403 |
| Reserva o SKU desconocidos | 404 |
| Stock insuficiente o transición de estado no permitida | 409 |
| Clave de idempotencia reutilizada con otro contenido | 422 |
| Una dependencia no está disponible | 503 |

### 7.3 Formato de error

Los errores siguen RFC 9457. Cada problema incluye un `code` estable, el `correlationId` y la ruta `instance`.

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

| Código | Estado | Significado |
|---|---|---|
| `OMS_REQ_001` | 400 | Petición no válida. |
| `OMS_REQ_002` | 422 | Clave de idempotencia reutilizada con otro contenido. |
| `OMS_SEC_001` | 401 | Autenticación necesaria. |
| `OMS_SEC_002` | 403 | Operación no concedida por el token. |
| `OMS_STOCK_001` | 409 | Stock insuficiente. |
| `OMS_STOCK_002` | 404 | SKU desconocido. |
| `OMS_RSV_001` | 404 | Reserva no encontrada. |
| `OMS_RSV_002` | 409 | Transición de reserva no permitida. |
| `OMS_SYS_001` | 503 | Dependencia no disponible; se puede reintentar. |
| `OMS_SYS_002` | 500 | Error inesperado; los detalles se registran, no se devuelven. |

Los errores de negocio se distinguen de los errores transitorios de infraestructura. Nunca se devuelven detalles internos
ni datos personales.

### 7.4 Eventos

#### Envoltorio

Todos los eventos tienen el mismo envoltorio. El `eventId` es la clave de deduplicación.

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

#### Eventos publicados

| Evento | Topic | Disparador | Datos principales |
|---|---|---|---|
| StockReserved | `oms.reservation.events` | Línea SOFT creada | línea, checkout, SKU, cantidad, centro, caducidad |
| ReservationConfirmed | `oms.reservation.events` | SOFT → HARD | línea, pedido, SKU, cantidad, centro |
| ReservationFulfilled | `oms.reservation.events` | Envío | línea, SKU, cantidad, centro |
| StockReleased | `oms.reservation.events` | Caducidad, cancelación, rechazo de pago, faltante o tiempo máximo de asignación | línea, cantidad, centro, `reason` |
| OrderReadyForPicking | `oms.order.events` | Pago confirmado | pedido, checkout, centro, artículos |
| OrderReassigned | `oms.order.events` | Reasignación correcta | pedido, centro original, nuevo centro, identificadores de línea fallida y nueva |
| FulfillmentException | `oms.order.events` | Reasignación fallida, pago tardío, tiempo máximo de asignación | pedido, SKU, cantidad, centro fallido, `reason` |
| CycleCountRequested | `oms.stock.events` | Faltante en picking | SKU, centro, cantidad que falta, si está bloqueado |
| AtpChanged | `oms.stock.events` | Cualquier cambio de stock | SKU, centro, ATP, versión, fecha de actualización |

Motivos de `FulfillmentException`: `NO_ALTERNATIVE_CENTER`, `SOURCING_UNAVAILABLE`, `LATE_PAYMENT`, `LATE_PAYMENT_OOS`,
`ALLOCATION_TIMEOUT`. Motivos de `StockReleased`: `EXPIRED`, `CANCELLED`, `PAYMENT_REJECTED`, `SHORT_PICK`,
`ALLOCATION_TIMEOUT`.

#### Eventos consumidos

| Evento | Topic | Comportamiento requerido |
|---|---|---|
| PaymentConfirmed | `payments.events` | Confirmar el checkout de forma idempotente (FR-PAY). `reservationId` y `paymentId` opcionales. |
| PaymentRejected | `payments.events` | Liberar las líneas SOFT activas. |
| ShortPickReported | `fulfillment.events` | Poner en cuarentena, compensar y reasignar (FR-SPK). |
| ShipmentConfirmed | `fulfillment.events` | Cumplir y descontar una sola vez (FR-SHP). Requiere `sourceVersion`. |
| PhysicalStockUpdated | `inventory.source.events` | Fijar el stock físico y el de seguridad si la versión es más reciente. |
| InventoryAdjusted | `inventory.source.events` | Aplicar una variación, opcionalmente liberando la cuarentena, si la versión es más reciente. |

Los esquemas formales están en [`contracts/events`](../../contracts/events) y [`contracts/asyncapi.yaml`](../../contracts/asyncapi.yaml).
Son propuestas hasta que los equipos responsables las confirmen.

## 8. Seguridad y auditoría

- Autenticar cada petición externa con tokens de portador OAuth 2.0 (JWT). El perfil `local` es el único que puede desactivarlo, solo para desarrollo.
- Autorizar la cancelación, la liberación de cuarentena, la reproducción y las operaciones administrativas con ámbitos separados.
- Cifrar el tráfico en tránsito y guardar las credenciales en un almacén de secretos aprobado.
- Registrar quién o qué hizo cada corrección manual de stock.
- Incluir el identificador de correlación en las respuestas, los logs y los eventos.
- No almacenar datos de tarjetas de pago.
- Eliminar los datos personales de logs y telemetría.
- Aplicar políticas de retención a los registros de negocio, auditoría, deduplicación y mensajes fallidos. Implementado para los registros de deduplicación; los mensajes fallidos siguen la retención del
  topic que fije la plataforma, y los registros de negocio y auditoría aún no están cubiertos.

## 9. Criterios de aceptación

| ID | Criterio |
|---|---|
| AC-01 | Concurrencia: con una sola unidad y muchas peticiones simultáneas, exactamente una tiene éxito y el ATP nunca es negativo. |
| AC-02 | Idempotencia: comandos duplicados con la misma clave y contenido crean una reserva y una asignación. |
| AC-03 | Publicación atómica: una reserva confirmada tiene su evento de outbox; una reserva revertida no tiene ninguno. |
| AC-04 | Caducidad: una ejecución pasa una línea SOFT caducada a EXPIRED, libera su cantidad una vez y publica `StockReleased`. |
| AC-05 | Pago: eventos `PaymentConfirmed` duplicados producen una reserva HARD y una única instrucción de picking. |
| AC-06 | Faltante: un centro alternativo válido cancela la línea fallida, excluye el centro fallido, crea una línea HARD y publica la reasignación. |
| AC-07 | Recuperación de proyección: tras la pérdida de datos de Redis, la proyección de ATP se reconstruye sin cambiar las reservas. |
| AC-08 | Envío: un envío y su actualización de inventario descuentan una sola vez, en cualquier orden de llegada. |
| AC-09 | Pago tardío: un pago posterior a la caducidad vuelve a reservar si hay stock, y se escala si no lo hay. |

## 10. Decisiones de negocio abiertas

Decididas en esta versión: la política de varias líneas (todo o nada en un centro), la recuperación de pagos tardíos, la
política de cuarentena por faltante, la regla de stock tras el envío y el tiempo máximo de asignación.

Siguen abiertas:

- Si se permite el envío dividido entre varios centros.
- Asignación parcial en checkouts de varias líneas.
- Quién informa al cliente de las reasignaciones o cancelaciones.
- Umbrales de aprobación para correcciones manuales de inventario.
- Si el TTL varía según el canal o el medio de pago.
- El número máximo de intentos de reasignación (10 por defecto, pendiente de confirmar).
- Retención del outbox tras su publicación.
- SLO numéricos de latencia, retraso de proyección y recuperación (ver la especificación técnica).
