[English](../en/implementation-guide.md) · **Español** · [Français](../fr/guide-implementation.md)

# Guía de implementación

Cómo se construyeron, paso a paso, las especificaciones [funcional](especificacion-funcional.md) y [técnica](especificacion-tecnica.md).
Cada paso puede probarse antes de empezar el siguiente.

## Comandos

```bash
mvn test      # pruebas unitarias, ArchUnit, pruebas de contrato y de nulabilidad; no necesita Docker
mvn verify    # además las pruebas de integración, que arrancan PostgreSQL, Kafka y Redis con Testcontainers
```

Las pruebas de integración necesitan un demonio de Docker. El primer `mvn verify` descarga las imágenes de los contenedores.

## Pasos de construcción

| # | Paso | Dónde | Comprobado por |
|---|---|---|---|
| 1 | Máquina de estados de la reserva, regla del ATP, estados de las sagas, eventos. Java puro e inmutable. | `oms-domain` | `ReservationTest` |
| 2 | Casos de uso y puertos. Las transacciones son un puerto, así que la capa no depende de ningún framework. | `oms-application` | `ReservationUseCasesTest` con adaptadores en memoria que revierten los cambios |
| 3 | Esquema, de las migraciones V1 a V4. | `oms-bootstrap/.../db/migration` | todas las pruebas de integración |
| 4 | Adaptadores de PostgreSQL: sentencias condicionales de stock, outbox, deduplicación, sagas. | `infrastructure.persistence` | `ConcurrencyIT`, `QuarantineIT` |
| 5 | Sourcing: `local` (ordenación en SQL) o `http` (timeouts, bulkhead, circuit breaker). | `infrastructure.sourcing` | `HttpSourcingAdapterTest`, `SourcingEnginePactTest` |
| 6 | API REST, problem details, ámbitos JWT, identificadores de correlación. | `infrastructure.web` | `ReservationApiIT` |
| 7 | Consumidores de Kafka con topics de reintento y mensajes fallidos. | `infrastructure.messaging` | `IncomingEventTest`, `ConsumedEventContractTest`, `EventFlowIT` |
| 8 | Proyección de Redis con escrituras versionadas y reconstrucción. | `infrastructure.redis` | `AvailabilityIT` |
| 9 | Trabajos de caducidad, tiempo máximo, reanudación de sagas y reconstrucción de la proyección bajo ShedLock. | `infrastructure.scheduling` | `MaintenanceJobsIT` |
| 10 | Reglas de arquitectura. | `HexagonalArchitectureTest` | `mvn test` |
| 11 | Conector Debezium del outbox. | `deploy/debezium` | ejecución manual, ver abajo |
| 12 | Envíos y tiempo máximo de asignación. | `ShipmentService`, `ReservationLifecycleService` | `ReservationUseCasesTest.Shipping`, `EventFlowIT`, `MaintenanceJobsIT` |
| 13 | Recuperación de pagos tardíos. | `LatePaymentService` | `ReservationUseCasesTest.PayingLate`, `ConcurrencyIT` |
| 14 | Contratos: esquemas JSON, AsyncAPI, Pact. | `contracts` | `PublishedEventContractTest`, `ConsumedEventContractTest`, `SourcingEnginePactTest` |

## Criterios de aceptación

| Criterio | Pruebas |
|---|---|
| AC-01 Concurrencia | `ConcurrencyIT.onlyOneBuyerGetsTheLastUnit`, `aHotSkuSellsExactlyItsStockAcrossCenters` |
| AC-02 Idempotencia | `ConcurrencyIT.simultaneousRequestsWithOneKeyReserveOnce` |
| AC-03 Publicación atómica | `ReservationApiIT.insufficientStockIsAProblemAndLeavesNothingBehind`, `EventFlowIT.theOutboxStoresACompleteEnvelope…` |
| AC-04 Caducidad | `ConcurrencyIT.severalExpiryWorkersReleaseEachReservationOnce` |
| AC-05 Confirmación de pago | `EventFlowIT.aRedeliveredPaymentConfirmsOnce`, `ConcurrencyIT.repeatedLatePaymentsReserveOnce` |
| AC-06 Faltante en picking | `EventFlowIT.aShortPickSurvivesTransientSourcingFailuresThroughRetryTopics` |
| AC-07 Recuperación de la proyección | `AvailabilityIT.rebuildsALostProjectionAndRanksCentersByProximity` |
| AC-08 Envío | `EventFlowIT.aShipmentAndItsStockUpdateDeductOnceInAnyOrder` |
| AC-09 Pago tardío | `ReservationUseCasesTest.PayingLate`, `ConcurrencyIT.paymentRacingExpirationHasOneWinner` |

Tras cada prueba de integración, `IntegrationTest` comprueba además que el stock reservado es igual a la suma de las reservas activas.

## Decisiones tomadas en esta versión

| Tema | Decisión | Dónde está |
|---|---|---|
| Envío | `ShipmentConfirmed` termina la retención y descuenta el stock una sola vez, guiado por `sourceVersion`. | `ShipmentService`, `JdbcInventoryAdapter.ship` |
| TTL de asignación | 14 días. Una línea HARD sin envío se libera y se escala. | `oms.reservation.hard-allocation-ttl` |
| Pago tardío | Volver a reservar en un checkout caducado; escalar si ya no hay stock; nunca reactivar un checkout cancelado. | `LatePaymentService` |
| Faltante en picking | `BY_REMAINING_STOCK`, umbral 2. Recuento cíclico en cada faltante. | `oms.reservation.quarantine-policy`, `quarantine-threshold` |
| Checkout de varias líneas | Todo o nada, en un único centro. | `CreateReservationService` |
| Caídas del sourcing durante la recuperación | Hasta 10 intentos y luego escalación. | `oms.reservation.max-resourcing-attempts` |

## Diferencias con la especificación

- Una fila de reserva contiene una sola línea de SKU. Las líneas de un checkout comparten `group_id`, que la API llama `reservationId`.
  Los eventos llevan `reservationId` y `lineId`. Los eventos de reserva se particionan por `lineId`.
- `stock_reservations` guarda el destino, porque la reasignación lo necesita.
- `AtpChanged` es un evento adicional. Lleva el ATP y la versión de la fila que se usan para ordenar las actualizaciones de la proyección.
- `ShipmentConfirmed`, `ReservationFulfilled` y `CycleCountRequested` son eventos adicionales.
- Redis guarda un hash por SKU, así que una consulta de disponibilidad necesita una lectura y ningún escaneo de claves.
- JDBC simple sustituye a JPA, porque el diseño depende de SQL condicional.
- No hay Spring State Machine: las transiciones son un `switch` en `ReservationStatus`.
- Los nombres de tablas y de enumeraciones usan `snake_case` (`inventory_stock`).
- El contrato del motor de sourcing, los nombres de topics y los datos de los eventos consumidos son propuestas en `contracts/`.

## Ejecutarlo en local

El perfil `local` desactiva la autenticación y crea los topics. Nunca debe usarse en otro entorno.

```bash
docker compose up -d --wait
mvn package -DskipTests
java -jar oms-bootstrap/target/oms-bootstrap-1.0.0-SNAPSHOT.jar --spring.profiles.active=local
curl -X POST -H 'Content-Type: application/json' -d @deploy/debezium/outbox-connector.json localhost:8083/connectors
```

Añade filas a `fulfillment_centers` y, después, envía eventos `PhysicalStockUpdated` al topic `inventory.source.events`.
`EventFlowIT` contiene un ejemplo de cada evento consumido.

Los demás entornos necesitan `DB_*`, `REDIS_*`, `KAFKA_BOOTSTRAP_SERVERS` y `OAUTH_JWK_SET_URI`. Define también
`SPRING_SECURITY_OAUTH2_RESOURCESERVER_JWT_ISSUER_URI`; si no, el emisor del token no se verifica.

## Verificado de extremo a extremo

En un entorno local (PostgreSQL, Redis, Kafka y Debezium 3.3), una actualización de stock, una reserva, un pago y un faltante
se ejecutaron contra la aplicación empaquetada. La reserva se reasignó de MADRID-01 a CENTRAL, y la disponibilidad siguió los
cambios a través de la proyección. Los flujos de envío y de pago tardío están cubiertos por las pruebas de integración, pero
no se repitieron en esta prueba manual.

## No implementado

- Asignación parcial, envío dividido y herramientas para reproducir mensajes fallidos.
- Limpieza de las tablas `outbox_events`, `processed_events` e `idempotency_keys`.
- Manifiestos de Kubernetes, pipeline de CI, documentación OpenAPI y pruebas de carga.
- Integración con Schema Registry y Pact Broker, y verificación del contrato en el proveedor.
- Límites de tasa y de tamaño de petición, que se supone que aplica el API gateway.
- Inyección de fallos para caídas de Kafka, pausas de CDC, conmutación de base de datos y terminación de pods.
