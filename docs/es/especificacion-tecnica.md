[English](../en/technical-specification.md) · **Español** · [Français](../fr/specification-technique.md)

# Especificación técnica — Orquestador de Stock y Reservas OMS

| | |
|---|---|
| Versión | 1.1 (alineada con la implementación) |
| Plataforma objetivo | Java 25, Spring Boot 4.2, PostgreSQL, Kafka, Redis, Kubernetes |
| Documentos relacionados | [Especificación funcional](especificacion-funcional.md) · [Arquitectura](arquitectura.md) · [Guía de implementación](guia-implementacion.md) |

## 1. Visión general de la arquitectura

El sistema es una aplicación hexagonal (puertos y adaptadores) dividida en cuatro módulos Maven. Las dependencias apuntan
solo hacia dentro:

```text
oms-domain  <-  oms-application  <-  oms-infrastructure  <-  oms-bootstrap
```

El código de dominio y de aplicación nunca importa tipos de Spring, JPA, Kafka, Redis o HTTP. Estos límites los hacen cumplir
pruebas ArchUnit que fallan la compilación (sección 17.2).

El diseño combina:

- Transacciones cortas y condicionales en PostgreSQL como única autoridad sobre el stock.
- Un outbox transaccional, publicado por Debezium CDC.
- Kafka con consumidores idempotentes, topics de reintento no bloqueantes y topics de mensajes fallidos.
- Una proyección versionada en Redis para las lecturas.
- Hilos virtuales para la E/S bloqueante, acotados por pools y timeouts.

## 2. Módulos

### 2.1 oms-domain

Java 25 puro, con anotaciones JSpecify únicamente:

- `Reservation`, `ReservationGroup`, `ReservationStatus` (con la tabla de transiciones), `StockPosition` (regla del ATP).
- `Sku`, `CenterId`, `Quantity`, `Destination`, `FulfillmentCenter`, `ReservationId`, `ReservationGroupId`.
- `FulfillmentSaga` y `LatePaymentSaga`: máquinas de estados de las dos recuperaciones de varias transacciones.
- `QuarantinePolicy`, los eventos de dominio (`DomainEvent`) y las excepciones de dominio.

### 2.2 oms-application

- **Puertos de entrada (casos de uso):** `CreateReservationUseCase`, `GetReservationUseCase`, `CancelReservationUseCase`,
  `ConfirmReservationUseCase`, `RejectPaymentUseCase`, `ExpireReservationsUseCase`, `ConfirmShipmentUseCase`,
  `HandleShortPickUseCase`, `RecoverLatePaymentsUseCase`, `UpdateInventoryUseCase`, `QueryAvailabilityUseCase`,
  `ProjectAvailabilityUseCase`.
- **Puertos de salida:** `TransactionPort`, `ClockPort` (hora de la base de datos), `ReservationRepositoryPort`, `InventoryPort`,
  `OutboxPort`, `ProcessedEventPort`, `IdempotencyPort`, `SourcingPort`, `SagaRepositoryPort`,
  `LatePaymentSagaRepositoryPort`, `AvailabilityProjectionPort`, `CenterDirectoryPort`, `MetricsPort`.
- **Servicios** que implementan los casos de uso. No contienen código de framework, así que se ejecutan en pruebas unitarias
  con adaptadores en memoria que revierten los cambios al fallar.

### 2.3 oms-infrastructure

- `persistence`: repositorios JDBC y las sentencias condicionales de stock, el escritor del outbox y las tablas de
  deduplicación y sagas. Se usa JDBC simple (`JdbcClient`) en lugar de JPA (ADR-6).
- `sourcing`: `LocalSourcingAdapter` (ordena los centros desde la base de datos del OMS) y `HttpSourcingAdapter` (llama al
  motor de sourcing con timeouts, un bulkhead y un circuit breaker).
- `redis`: la proyección de ATP.
- `web`: controladores REST, problem details, configuración de seguridad e identificadores de correlación.
- `messaging`: listeners de Kafka, la anotación de reintento y de mensajes fallidos, y el análisis de eventos.
- `scheduling`: trabajos protegidos con ShedLock.
- `observability`: métricas de Micrometer.

### 2.4 oms-bootstrap

Punto de entrada de Spring Boot, propiedades de configuración, cableado de los casos de uso, `application.yml` y las
migraciones de Flyway. No contiene reglas de negocio.

## 3. Modelo de concurrencia

### 3.1 Hilos virtuales

Los hilos virtuales están activados (`spring.threads.virtual.enabled=true`). No añaden capacidad aguas abajo, así que cada
recurso tiene un límite explícito:

| Recurso | Límite |
|---|---|
| Pool JDBC | `DB_POOL_SIZE` (20 por defecto) |
| Sentencias de base de datos | timeout de consulta de 5 s; timeout de transacción de 10 s |
| HTTP de sourcing | timeout de conexión de 500 ms, de lectura de 2 s, 50 llamadas concurrentes |
| Redis | timeout de 250 ms |
| Consumidores de Kafka | `KAFKA_CONCURRENCY` (3 por defecto) |

No se usa estado local al hilo para datos de negocio. El identificador de correlación viaja en el MDC para los logs y en
parámetros explícitos para los eventos.

### 3.2 Asignación atómica de stock

Los bloqueos distribuidos nunca protegen la asignación normal. Los cambios de stock son sentencias condicionales únicas:

```sql
-- reservar
UPDATE inventory_stock
SET reserved_qty = reserved_qty + :quantity, version = version + 1, updated_at = CURRENT_TIMESTAMP
WHERE sku = :sku AND center_id = :centerId
  AND quarantine = FALSE
  AND physical_qty - reserved_qty - quarantined_qty - safety_stock >= :quantity
RETURNING *;
```

Cero filas afectadas significa stock insuficiente o no elegible. La liberación, el envío y la cuarentena siguen el mismo
patrón (`reserved_qty >= :quantity`). La transición de estado de la reserva se comprueba en el dominio y se persiste con una
condición de versión, de modo que una línea solo se libera desde un estado activo.

### 3.3 Límites de las transacciones

Cada caso de uso se ejecuta en transacciones locales cortas. Las llamadas remotas nunca se ejecutan dentro de una transacción.

| Operación | Contenido de la transacción |
|---|---|
| Crear reserva | Comprobar la clave de idempotencia → asignación condicional por línea → insertar líneas → eventos de outbox → guardar el resultado. El sourcing se ejecuta antes, fuera de la transacción. Un conflicto en un centro revierte ese centro y prueba el siguiente. |
| Confirmar pago | Registrar el identificador del evento → bloquear las líneas del checkout → SOFT → HARD → outbox. Un identificador duplicado termina el trabajo. |
| Caducar | Una transacción por checkout: bloquear → volver a comprobar estado y plazo → liberar → outbox. |
| Faltante en picking | Transacción A: registrar el evento, marcar la línea fallida, poner en cuarentena, crear la fila de saga, outbox. Sourcing (fuera). Transacción B: bloquear la saga, reservar en el primer centro con stock, crear el reemplazo, outbox. |
| Pago tardío | Iniciar la recuperación (fila de saga) en la transacción del pago. Cada intento: sourcing (fuera) → reservar y escribir las nuevas líneas en una transacción. |
| Envío | Registrar el evento → bloquear las líneas → FULFILLED → descontar stock → outbox. |

### 3.4 Bloqueos y aislamiento

- Se usa READ COMMITTED. Todas las invariantes de stock se aplican con escrituras condicionales y restricciones CHECK.
- Las líneas de un checkout se bloquean con `SELECT ... FOR UPDATE`, siempre en el mismo orden de SKU, lo que evita
  interbloqueos entre checkouts de varias líneas (probado en `ConcurrencyIT`).
- Cambiar el nivel de aislamiento exige antes pruebas de carga y de interbloqueos.

## 4. Persistencia

El esquema lo definen las migraciones de Flyway de `oms-bootstrap/src/main/resources/db/migration`.

| Tabla | Finalidad | Restricciones clave |
|---|---|---|
| `fulfillment_centers` | Centros, tipo, país, código postal, indicador de activo. | Comprobación del tipo de cumplimiento. |
| `inventory_stock` | Cantidades física, reservada, en cuarentena y de seguridad; indicador de cuarentena; versión de origen. | PK (`sku`, `center_id`); CHECK de no negatividad. |
| `stock_reservations` | Una fila por línea de SKU: grupo de checkout, pedido o carrito, centro, cantidad, destino, estado, caducidad, línea original. | Comprobación de estado; SOFT exige caducidad; HARD la prohíbe; cantidad > 0; como máximo un reemplazo por línea. |
| `outbox_events` | Envoltorios completos de eventos (JSONB). | PK `event_id`. |
| `processed_events` | Identificadores de eventos consumidos. | PK `event_id`. |
| `idempotency_keys` | Claves de idempotencia con el hash de la petición y el recurso resultante. | PK de la clave. |
| `fulfillment_sagas` | Recuperaciones de faltantes. | PK = identificador del evento que la inicia. |
| `late_payment_sagas` | Recuperaciones de pagos tardíos. | PK = identificador del evento de pago; una por checkout (grupo único). |
| `shedlock` | Bloqueos de clúster para los trabajos programados. | PK nombre. |

Los índices dan soporte a la consulta de caducidad (índice parcial sobre líneas SOFT), a la consulta de envío y de tiempo
máximo (índice parcial sobre líneas HARD), a las consultas de sagas pendientes, y a las búsquedas por pedido, grupo y SKU-centro.

**Nomenclatura.** Tablas y columnas usan `snake_case`. La especificación original usaba nombres sin separar; se
sustituyeron durante la implementación.

## 5. Reglas de estado de las reservas

```text
SOFT  -> HARD, EXPIRED, CANCELLED
HARD  -> FULFILLED, CANCELLED, CANCELLED_SHORT_PICK, ALLOCATION_TIMED_OUT
EXPIRED, CANCELLED, CANCELLED_SHORT_PICK, FULFILLED, ALLOCATION_TIMED_OUT -> (ninguno)
```

La tabla de transiciones es un `switch` en `ReservationStatus`. Un reemplazo es siempre una línea nueva
(`replacementAt`, `reservedAgainAt`); la línea fallida nunca se reutiliza.

## 6. Planificador de caducidad

| Parámetro | Por defecto |
|---|---|
| Intervalo | 30 s (`oms.scheduling.expiry-interval`) |
| Tamaño de lote | 500 líneas (`oms.reservation.expiry-batch-size`) |
| Bloqueo | ShedLock, nombre `releaseExpiredSoftReservations`, bloqueo de como máximo 5 minutos, reloj de la base de datos |
| Reloj | `CURRENT_TIMESTAMP` de PostgreSQL (BR-012) |

La selección usa el índice:

```sql
SELECT reservation_id, group_id FROM stock_reservations
WHERE status = 'SOFT' AND expires_at < CURRENT_TIMESTAMP
ORDER BY expires_at, reservation_id
LIMIT 500;
```

El estado y el plazo se vuelven a comprobar bajo el bloqueo de fila, porque un pago puede competir con la caducidad. Una
ejecución procesa hasta 20 lotes completos consecutivos.

Otros trabajos programados:

| Trabajo | Intervalo por defecto | Bloqueo |
|---|---|---|
| Liberar líneas SOFT caducadas | 30 s | `releaseExpiredSoftReservations` |
| Dar por vencidas las líneas HARD sin envío | 1 h | `timeOutStaleAllocations` |
| Reanudar sagas pendientes de faltante y de pago tardío | 1 min | `resumePendingSagas` |
| Reconstruir la proyección de ATP desde el stock | 15 min | `rebuildAtpProjection` (bloqueo de 30 min) |

## 7. Faltantes y sagas

### 7.1 Faltante en picking

1. La transacción A registra el evento, marca la línea HARD como CANCELLED_SHORT_PICK, libera sus unidades reservadas y pone en
   cuarentena las unidades que faltan según la política (sección 6.1 de la especificación funcional), inserta una fila de
   `fulfillment_sagas` en estado RESOURCING, y escribe `StockReleased`, `AtpChanged` y `CycleCountRequested`.
2. Se pide al sourcing candidatos, excluyendo todos los centros ya fallidos para este SKU. El resultado se vuelve a filtrar
   en la aplicación, de modo que una exclusión no puede saltarse (BR-009).
3. La transacción B bloquea la saga, reserva en el primer candidato que aún tiene stock, inserta la línea de reemplazo,
   marca la saga como REASSIGNED y escribe `OrderReassigned`. Si ningún candidato sirve, la saga pasa a FAILED y se escribe una
   `FulfillmentException`.
4. Una caída del sourcing incrementa el contador de intentos de la saga. El evento reentregado, o el trabajo
   `resumePendingSagas`, la retoman. Tras `oms.reservation.max-resourcing-attempts` intentos, la saga falla y se escala.

El identificador de la saga es el del evento que la inicia; así, una reentrega encuentra su propia saga en lugar de crear otra.

### 7.2 Pago tardío

1. Un `PaymentConfirmed` para un checkout cuyas líneas están todas en EXPIRED crea una fila de `late_payment_sagas` en RESERVING.
2. Cada intento vuelve a reservar todas las líneas: primero en el centro original y después en los centros que proponga el
   sourcing. La reserva es una nueva línea HARD vinculada a la caducada, y se escribe `OrderReadyForPicking`.
3. Si ningún centro tiene stock, la saga pasa a FAILED y cada línea produce `FulfillmentException(LATE_PAYMENT_OOS)`.
4. Un checkout cancelado nunca se reactiva; el pago produce `FulfillmentException(LATE_PAYMENT)` (BR-017).

### 7.3 Envío

`ShipmentConfirmed` lleva `sourceVersion`, la versión del libro de salida de mercancía en la misma secuencia que los eventos de
inventario de ese SKU y centro. La sentencia de inventario:

- siempre reduce el stock reservado en la cantidad enviada;
- reduce el stock físico solo si el `source_version` de la fila es anterior a la versión del envío, de modo que una
  instantánea de inventario que ya refleja la salida de mercancía no vuelve a descontar;
- avanza `source_version` hasta el mayor de los dos valores.

Si la instantánea física llega después del envío con una versión que ya incluye la salida de mercancía, se aplica sin otro
descuento. Una instantánea desfasada que llega más tarde se ignora (FR-INV-004).

## 8. Diseño de Kafka

### 8.1 Topics

| Topic | Sentido | Clave de partición |
|---|---|---|
| `oms.reservation.events` | publicado | identificador de línea |
| `oms.order.events` | publicado | identificador de pedido |
| `oms.stock.events` | publicado | `sku:centerId` |
| `payments.events` | consumido | identificador de pedido |
| `fulfillment.events` | consumido | identificador de pedido |
| `inventory.source.events` | consumido | `sku:centerId` |

Los nombres son configurables (`oms.kafka.topics.*`). Los nombres de producción siguen la convención de la organización y
deben confirmarlos los equipos responsables.

### 8.2 Semántica de entrega

El transporte es al menos una vez. Los efectos son exactamente una vez en el sentido de negocio gracias a:

- transacciones atómicas de base de datos;
- identificadores de evento únicos en `processed_events`;
- transiciones de estado idempotentes;
- claves de partición deterministas;
- el outbox transaccional.

El sistema no afirma una entrega exactamente una vez de extremo a extremo.

### 8.3 Reintentos y mensajes fallidos

`@NonBlockingRetry` envuelve cada listener:

- hasta 7 intentos (`oms.kafka.retry.attempts`), con backoff exponencial de 1 s a 30 s y jitter, alrededor de un minuto en total;
- por tanto, cada topic de origen necesita los topics de reintento `-retry-0` a `-retry-5` y `-dlt`;
- los topics de reintento usan sufijos con el índice (`payments.events-retry-0`, …), de modo que los nombres no cambian entre reinicios;
- `DomainException` e `InvalidEventException` se excluyen de los reintentos e van directamente al topic de mensajes fallidos
  (`payments.events-dlt`);
- un `@DltHandler` registra el mensaje fallido como métrica y entrada de log, y el registro se conserva en el topic para inspección.

Los fallos se clasifican así:

- **Reintentables:** timeouts, fallos de conexión, errores transitorios de base de datos, dependencias no disponibles.
- **No reintentables:** JSON malformado, campos obligatorios ausentes, `eventVersion` no soportada, estados imposibles.

La reproducción de mensajes fallidos es una operación manual y autorizada. `{topic}` es el topic de origen, por ejemplo `payments.events`:

```text
GET  /actuator/deadletters                      # mensajes retenidos por topic de origen (oms:operate)
GET  /actuator/deadletters/{topic}?limit=20     # registros, causas y contenido; admite ?fromOffset= (oms:operate)
POST /actuator/deadletters/{topic}              # reproducir, máximo 100 registros (oms:replay)
     {"partition": 0, "offset": 12, "count": 1}
```

- La reproducción ejecuta el listener del topic de origen dentro del servicio. No se publica nada en Kafka, así que los
  demás consumidores de un topic compartido no reciben el evento otra vez.
- Un lote se reproduce en orden de offset y se detiene en el primer fallo. El registro permanece en el dead-letter topic.
- `PROCESSED` significa que el listener no dio error, no que haya cambiado el estado: los duplicados y las versiones de
  inventario obsoletas se ignoran igual que en una reentrega. Un `InventoryAdjusted` anterior a la versión actual de la
  fuente no tiene efecto.
- Antes de reproducir un evento antiguo, comprueba que siga siendo aplicable: un `PaymentRejected` sin `reservationId`
  actúa sobre la última reserva SOFT del pedido.
- Cada reproducción se registra en el log con el sujeto del token y se cuenta en `oms.events.dead_letter_replays`.
- Se rechaza un mensaje fallido más antiguo que `oms.retention.processed-events`, porque puede que ya no se recuerde una
  reproducción anterior.

### 8.4 Envoltorio y versiones de eventos

Los campos del envoltorio y los datos de cada evento se definen en la especificación funcional (sección 7.4) y en
`contracts/events`. `eventVersion` es 1. Dentro de una versión, los cambios son compatibles hacia atrás: se pueden añadir
campos, pero nunca eliminarlos ni cambiar su tipo.

## 9. Outbox y CDC

Cada cambio de negocio escribe sus eventos en `outbox_events` en la misma transacción. La implementación de `OutboxPort` está
anotada con `Propagation.MANDATORY`, de modo que escribir un evento fuera de una transacción falla.

El conector Debezium de PostgreSQL (`deploy/debezium/outbox-connector.json`) lee las inserciones confirmadas con el plugin
`pgoutput` y las enruta con el enrutador de eventos de outbox:

- la ruta es la columna `aggregate_type` (`reservation`, `order`, `stock`), dando `oms.<agregado>.events`;
- la clave de partición es `aggregate_id`;
- el valor es el envoltorio almacenado; las actualizaciones y los borrados se omiten.

Requisitos de CDC de la especificación original y su estado:

| Requisito | Estado |
|---|---|
| Capturar solo inserciones confirmadas | Hecho (replicación lógica). |
| Conservar los identificadores de evento | Hecho. |
| Enrutar por tipo de evento | Hecho (por tipo de agregado). |
| Conservar el orden de los agregados | Hecho (clave de partición). |
| Vigilar el retraso del conector | Las métricas del conector deben conectarse en la plataforma. |
| Reiniciar sin pérdidas | Hecho (offsets del slot de replicación). |
| Limpiar las filas publicadas | No hecho; ver decisiones abiertas. |

Los consumidores siguen siendo idempotentes, porque CDC y Kafka pueden reentregar.

## 10. Proyección de ATP (Redis)

### 10.1 Diseño de claves

Un hash por SKU: `oms:atp:{sku}`, con un campo por centro. Cada valor es `version|atp|updatedAt`.

```text
HGET oms:atp:SKU-001 MADRID-01  ->  "12|4|2026-12-23T12:00:00Z"
```

Un único `HGETALL` responde a una consulta de disponibilidad.

### 10.2 Reglas de la proyección

- Un script Lua escribe un valor solo si su versión es mayor o igual que la almacenada. Las actualizaciones antiguas se descartan (BR-015).
- La proyección se escribe a partir de eventos `AtpChanged`, que llevan el ATP autoritativo y la versión de la fila.
- El trabajo de reconstrucción recalcula cada posición desde `inventory_stock` en páginas de 1000. Nunca cambia las reservas.
- Las entradas no caducan. El trabajo de reconstrucción y las reglas de versión hacen innecesaria la caducidad.
- Redis nunca es una entrada para una reserva (FR-AVL-005).

### 10.3 Consistencia y degradación

La API de disponibilidad tiene consistencia eventual. Una respuesta positiva desfasada puede dar lugar a un 409 controlado en el
momento de reservar, nunca a una venta por encima del stock.

- Redis no disponible: la disponibilidad responde 503; las reservas siguen funcionando a través de PostgreSQL (probado en `AvailabilityIT`).
- SKU conocido en PostgreSQL pero ausente en Redis: 503 con el mensaje "no disponible temporalmente", no "desconocido" (FR-AVL-007).

## 11. Integración con sourcing

`SourcingPort` recibe las líneas (SKU y cantidad), el destino, los centros excluidos, el identificador del pedido y el
identificador de correlación, y devuelve los centros candidatos ordenados.

**Adaptador local (por defecto).** Ordena los centros activos del país de destino por proximidad del código postal y, después,
por el menor stock restante de las líneas pedidas.

**Adaptador HTTP.** Llama a `POST /api/v1/sourcing/candidates` con un cuerpo JSON que contiene `items`, `country`,
`postalCode`, `excludedCenterIds`, `orderId`, y una cabecera `X-Correlation-Id`. La respuesta es
`{"candidates": [{"centerId": "..."}]}`.

Requisitos técnicos aplicados por el adaptador HTTP:

- timeouts de conexión y de lectura;
- un bulkhead (no espera por un hueco);
- un circuit breaker (se abre con un 50 % de fallos sobre 20 llamadas y permanece abierto 10 s);
- métricas por resultado (`oms.sourcing.calls`);
- sin reintentos: lo deciden los llamadores, porque la operación no siempre es segura de repetir.

El contrato lo verifica una prueba Pact (`contracts/pacts`). Es una propuesta hasta que el equipo del motor de sourcing la verifique.

## 12. Adaptador REST

- Spring Web MVC sobre hilos virtuales.
- Validación con Bean Validation en la frontera, traducida a `OMS_REQ_001`.
- Problem details RFC 9457 con `code` y `correlationId` (sección 7.3 de la especificación funcional).
- `Idempotency-Key` obligatoria en la creación y en la cancelación de reservas.
- `X-Correlation-Id` se acepta del llamador si cumple `[A-Za-z0-9._-]{1,100}`; si no, se genera.
- Los controladores llaman solo a puertos de entrada (lo verifica ArchUnit).
- El tamaño de las peticiones y los límites de tasa los aplica el API gateway, no el servicio.
- La documentación OpenAPI aún no se publica.

## 13. Seguridad

- Servidor de recursos OAuth 2.0 con validación de JWT (`spring.security.oauth2.resourceserver`).
- Ámbitos: `reservations:write` (crear), `reservations:cancel` (cancelar), `oms:operate` (endpoints de actuator), `oms:replay` (reproducción de mensajes fallidos).
- El perfil `local` desactiva la autenticación. Nunca debe ejecutarse fuera del equipo de un desarrollador.
- Las ACL de Kafka por productor y consumidor, la autenticación de Redis y los usuarios de base de datos con mínimo privilegio son
  requisitos de la plataforma, no están configurados en esta aplicación.
- Los secretos llegan por variables de entorno que la plataforma inyecta desde su almacén de secretos.

## 14. Observabilidad

### 14.1 Métricas

| Métrica | Tipo | Etiquetas |
|---|---|---|
| `oms.reservations.attempts` | contador | `outcome` (created, replayed, out_of_stock, sourcing_unavailable) |
| `oms.allocation.conflicts` | contador | |
| `oms.reservations.expired` | contador | |
| `oms.reservations.expiry.backlog` | medidor | líneas SOFT vencidas aún no liberadas |
| `oms.reservations.expiry.oldest.seconds` | medidor | antigüedad de la línea SOFT vencida más antigua |
| `oms.reservations.allocation.timeouts` | contador | alertar ante cualquier incremento |
| `oms.payments.late` | contador | `outcome` (recovered, out_of_stock, unavailable, escalated) |
| `oms.resourcing` | contador | `outcome` (reassigned, no_alternative, unavailable) |
| `oms.sagas.pending` | medidor | sagas pendientes de faltante y de pago tardío |
| `oms.sourcing.calls` | temporizador | `outcome` |
| `oms.events.dead_letters` | contador | `topic` |

La especificación original pide además el retraso de los consumidores de Kafka, el retraso del outbox hacia Kafka, el
retraso de la proyección de Redis y la utilización del pool de base de datos. Estas métricas vienen de las de Kafka, Debezium
y Hikari de la plataforma y deben incluirse en los paneles.

### 14.2 Trazas y logs

OpenTelemetry (`spring-boot-starter-opentelemetry`) instrumenta HTTP, JDBC, Kafka y Redis. Los logs son estructurados y llevan
el identificador de correlación en el MDC. No se registran datos personales ni datos de pago.

### 14.3 Alertas

Alertar sobre: retraso sostenido del outbox o de CDC; retraso de consumidores por encima del umbral; crecimiento del
backlog de caducidad; cualquier mensaje fallido; incremento de los tiempos máximos de asignación; crecimiento de sagas
pendientes; fallos de sourcing; agotamiento del pool de base de datos; retraso de la proyección de Redis.

## 15. Resiliencia

| Fallo | Comportamiento |
|---|---|
| Redis no disponible | Las reservas continúan; la disponibilidad responde 503. |
| Kafka no disponible | Las transacciones de negocio se confirman en el outbox; la publicación se reanuda tras la recuperación. |
| CDC no disponible | El outbox se acumula; las alertas saltan antes de los límites de retención. |
| Sourcing no disponible | Las nuevas reservas fallan rápido con 503. Los faltantes y los pagos tardíos conservan su saga y reintentan. |
| PostgreSQL no disponible | Fallan las operaciones que cambian stock. Nunca se aceptan reservas de forma optimista. |
| Pago o evento de WMS duplicado | No-op idempotente. |
| Pod terminado a mitad de un evento | La transacción se revierte; el evento se reentrega y reanuda su saga. |
| Falla un pod | Los demás pods siguen; ShedLock y el rebalanceo de Kafka preservan el procesamiento. |

## 16. Rendimiento y capacidad

Objetivos que deben validarse con pruebas de carga (primeras medidas, en una sola máquina de desarrollo, en `load/README.md`):

| Objetivo | Valor inicial |
|---|---|
| Latencia de lectura de disponibilidad | p95 por debajo de 30 ms con Redis sano |
| Latencia de reserva | a fijar tras las pruebas de base de datos y de sourcing; seguir p50, p95 y p99 por separado |
| Venta por encima del stock | ninguna, con la concurrencia máxima modelada |
| Retraso de la proyección | p95 y máximo por definir |
| Reservas caducadas | procesadas dentro del intervalo del planificador más el tiempo de backlog |
| Punto de recuperación | no se pierde ninguna reserva confirmada |

Los modelos de capacidad deben incluir la concurrencia del Black Friday, el sesgo de SKU muy demandados, los límites de
conexiones, el número de particiones, el rendimiento de Redis, el crecimiento del outbox durante caídas y la retención de mensajes fallidos.

## 17. Estrategia de pruebas

### 17.1 Pruebas unitarias y de contrato

| Área | Pruebas |
|---|---|
| Dominio | Tabla de transiciones; invariantes de cantidad; regla del ATP; transiciones de sagas; construcción de reemplazos y de pagos tardíos. |
| Aplicación | Todos los casos de uso con adaptadores en memoria: creación, paso entre centros, repeticiones, pagos tardíos, faltantes, envíos, tiempos máximos, umbrales de cuarentena. |
| Infraestructura | Análisis de eventos; cliente de sourcing contra un servidor HTTP local (timeouts, circuit breaker, cabeceras); conformidad de esquemas de eventos publicados y consumidos; prueba Pact del motor de sourcing. |

### 17.2 Pruebas de arquitectura

`HexagonalArchitectureTest` (ArchUnit, 23 reglas) comprueba:

- que las capas solo dependen hacia dentro, y que ninguna capa se accede desde fuera de las capas permitidas;
- que el código de dominio es Java puro con JSpecify;
- que el código de aplicación solo depende de dominio y aplicación;
- que los puertos son interfaces; los servicios implementan puertos de entrada; los adaptadores implementan puertos de salida;
- que los controladores solo llaman a puertos de entrada y los listeners de Kafka solo llaman a casos de uso;
- que nada envía a Kafka directamente (los eventos pasan por el outbox);
- que no hay ciclos entre paquetes ni dependencias entre adaptadores de infraestructura;
- que el código central nunca lee el reloj del sistema; la hora de la reserva es la de la base de datos;
- que las dependencias se inyectan por constructor;
- que todos los listeners tienen reintentos configurados, y que las excepciones del núcleo están clasificadas.

Una primera salvaguarda comprueba que cada capa se importa realmente. Sin ella, un lector de bytecode que fallase en silencio
haría que las reglas pasaran en vacío.

### 17.3 Nulabilidad

Los paquetes son `@NullMarked`. NullAway se ejecuta durante la compilación del código de producción (perfil `nullness`, activo por
defecto en Maven). El código de prueba queda excluido.

### 17.4 Pruebas de integración

Se ejecutan contra PostgreSQL 17, Kafka 4.1 y Redis 7 reales, con Testcontainers (`mvn verify`):

| Clase | Cubre |
|---|---|
| `ReservationApiIT` | Contrato REST, códigos de estado, formato de problemas, repeticiones, ámbitos, validación. |
| `ConcurrencyIT` | Una unidad frente a 100 compradores; un SKU muy demandado entre centros; peticiones idénticas simultáneas; checkouts de varias líneas en orden opuesto; pago frente a caducidad; cancelación frente a pago; varios trabajadores de caducidad; faltantes duplicados; correcciones de stock compitiendo con reservas. |
| `EventFlowIT` | Pagos reentregados; rechazos; faltantes con topics de reintento; una saga terminada por el trabajo de recuperación; orden del inventario; mensajes fallidos; envoltorios de outbox; envío en cualquier orden. |
| `KafkaOutageIT` | Reservas y readiness con el broker congelado; los consumidores se recuperan. |
| `DatabaseOutageIT` | Una base de datos muda da 503 en tiempo acotado; una conexión cortada a mitad de transacción surte efecto una sola vez. |
| `CdcOutageIT` | Los eventos escritos y purgados con Debezium en pausa se publican igualmente. |
| `QuarantineIT` | Cada política y umbral de cuarentena, contra el SQL. |
| `AvailabilityIT` | Reconstrucción y ordenación de la proyección; proyección alimentada por Kafka; orden de versiones; caída de Redis. |
| `MaintenanceJobsIT` | Comportamiento del bloqueo de clúster de los trabajos de caducidad y de tiempo máximo. |

Cada prueba de integración termina comprobando la invariante de que el stock reservado es igual a la suma de las reservas activas.

### 17.5 Inyección de fallos

Implementado: Redis pausado (`AvailabilityIT`), sourcing que falla a voluntad (`FaultySourcing`) y eventos reentregados.
Aún no implementado: caída de Kafka, pausa de CDC, conmutación de base de datos y terminación de pods durante el procesamiento.

## 18. Despliegue

- La imagen de contenedor y los manifiestos de Kubernetes aún no están en el repositorio.
- La disponibilidad depende solo de PostgreSQL, así que una caída de Redis o de Kafka degrada el servicio sin reiniciarlo.
- La vitalidad no depende de los sistemas aguas abajo.
- Apagado controlado: `server.shutdown=graceful`, 30 s por fase de apagado.
- El presupuesto de interrupción de pods, las peticiones de recursos y el escalado horizontal se definirán con pruebas de carga.
- Los hilos virtuales no justifican una concurrencia sin límite: los tamaños de pool y los límites de tasa siguen siendo explícitos.

## 19. Evolución del esquema

- Los cambios de esquema son compatibles hacia atrás durante los despliegues graduales.
- Los cambios aditivos se publican antes que el código que los usa; los destructivos esperan a que las versiones antiguas desaparezcan.
- Las migraciones son scripts de Flyway. Se incluyen V1 a V4. V4 amplía la comprobación de estados y añade la tabla de pagos tardíos.
- Las migraciones de tablas grandes evitan bloqueos exclusivos largos; los índices se crean teniendo en cuenta el volumen de producción.
- Los esquemas de eventos siguen la política de compatibilidad de la sección 8.4.

## 20. Puertas de calidad de CI/CD

El pipeline ejecuta, en orden: compilación con Java 25; NullAway; pruebas unitarias; pruebas de arquitectura; pruebas de
integración; pruebas de contrato; análisis estático; análisis de vulnerabilidades de dependencias e imágenes; validación de
migraciones; comprobación de regresiones de rendimiento en las rutas de asignación; validación de los manifiestos de despliegue.
En este repositorio solo están configuradas las seis primeras, en
`.github/workflows/ci.yml`; las pruebas de contrato cubren los esquemas de eventos y el lado consumidor del Pact.

### Retención

Un job horario borra los registros técnicos por lotes, cada uno con su propio commit:

| Tabla | Se borra cuando | Propiedad |
|---|---|---|
| `outbox_events` | Tiene 7 días. Debezium lee el write-ahead log e ignora los borrados. No se archivan. | `oms.retention.outbox` |
| `processed_events` | Tiene 30 días. Debe superar la retención de los topics consumidos. | `oms.retention.processed-events` |
| `idempotency_keys` | Ha pasado `expires_at`. | `oms.reservation.idempotency-retention` |

## 21. Operaciones

Se necesitan runbooks para:

1. Reproducir un evento de mensajes fallidos.
2. Reconstruir la proyección de ATP de Redis (`ProjectAvailabilityUseCase.rebuild`).
3. Recuperar un conector de CDC parado.
4. Investigar el retraso del outbox.
5. Liberar la cuarentena tras una comprobación de stock (`InventoryAdjusted` con `releaseQuarantine`).
6. Gestionar un pago tardío o una escalación `LATE_PAYMENT_OOS`.
7. Conciliar inventario y reservas.
8. Gestionar una saga atascada.
9. Investigar un `ALLOCATION_TIMEOUT`.
10. Escalar consumidores sin romper el orden de las particiones.
11. Limpiar de forma segura los registros de deduplicación e idempotencia.

## 22. Decisiones y preguntas abiertas

| Tema | Estado |
|---|---|
| Java 25 y Spring Boot 4.2 como objetivo | Adoptado. |
| Disponibilidad en la misma aplicación Web MVC (no WebFlux) | Adoptado; un servicio de lectura separado sigue siendo una opción para volúmenes de lectura muy altos. |
| Archivado del outbox antes de borrar | Abierto. Las filas se borran a los 7 días sin archivarse. |
| Tecnología de esquemas de eventos | JSON Schema, con compatibilidad BACKWARD; el registro se elegirá con el equipo de plataforma. |
| Cuarentena por faltante | Decidido: `BY_REMAINING_STOCK` con umbral 2. |
| Recuperación de pagos tardíos | Decidido: volver a reservar y, si no hay stock, escalar con `LATE_PAYMENT_OOS`. |
| Semántica de transacciones de varios artículos | Decidido: todo o nada en un centro. |
| ShedLock con un líder frente a varios trabajadores | Decidido: ShedLock; la consulta de caducidad y los bloqueos de fila ya hacen seguros varios trabajadores. |
| SLO numéricos | Abierto; a fijar con las pruebas de carga. |
