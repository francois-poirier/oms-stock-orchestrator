[English](../en/interview-guide.md) · **Español** · [Français](../fr/guide-entretien.md)

# Guía de entrevista técnica — Tech Lead / Arquitecto (Orquestador de Reservas y Stock)

Esta guía recoge tres preguntas de entrevista para un rol de Tech Lead / Arquitecto en un sistema de gestión de pedidos (OMS)
basado en Java, Spring Boot y Apache Kafka. Cada pregunta incluye un escenario y una respuesta modelo. Las respuestas se
refieren al diseño descrito en el documento de [arquitectura](arquitectura.md).

---

## Pregunta 1: Alta concurrencia, protección de sistemas legados y cero ventas por encima del stock

### Escenario planteado

> *"Son las 22:00 del jueves previo al Black Friday. Lanzamos una oferta relámpago de una consola con solo 500 unidades repartidas
> entre nuestro almacén central y 30 tiendas físicas. En 10 segundos entran 80.000 usuarios a la ficha del producto y 5.000 pulsan
> 'Comprar' casi a la vez. Mientras tanto, en las tiendas sigue habiendo ventas en caja que reportan a nuestro SAP central cada pocos
> segundos. ¿Cómo evitas que el sistema se caiga, que tumbemos SAP con tantas consultas y, sobre todo, que vendamos 540 consolas
> teniendo solo 500?"*

### Respuesta modelo

SAP está diseñado para consistencia transaccional y contabilidad, no para soportar miles de consultas concurrentes por segundo.
La solución tiene tres frentes:

1. **Proteger las lecturas (CQRS y caché distribuida).**
   - La web y la app nunca consultan directamente a SAP ni a la base de datos transaccional.
   - SAP y las cajas publican los cambios de stock como eventos en **Apache Kafka**. Una proyección calcula el
     Available-to-Promise (ATP) y lo escribe en un clúster de **Redis**. Así se absorben 80.000 consultas simultáneas con
     latencias inferiores a 30 ms.

2. **Proteger a SAP de los picos de escritura (*backpressure* e ingesta controlada).**
   - Cuando entran 5.000 intentos de compra en pocos segundos, los pedidos confirmados se encolan de forma asíncrona en **Kafka**.
   - Un consumidor los envía a SAP a un ritmo controlado, por ejemplo 20–50 pedidos por segundo, de modo que el pico nunca llega al núcleo.

3. **Garantizar cero ventas por encima del stock (atomicidad y colchón de seguridad).**
   - **Exclusión mutua sin cuello de botella:** el servicio de reservas evita bloqueos distribuidos pesados. Ejecuta una única
     actualización condicional en la base de datos que crea una reserva temporal (`SOFT`) con caducidad:
     `UPDATE inventory_stock SET reserved_qty = reserved_qty + 1 WHERE sku = ? AND center_id = ? AND (physical_qty - reserved_qty - safety_stock) >= 1`.
     Exactamente una fila cambia, o la petición falla por stock insuficiente.
   - **Colchón de seguridad:** las unidades de tienda llevan un margen que absorbe el desfase entre que un cliente coge el
     producto del estante y la caja lo registra.

---

## Pregunta 2: Consistencia distribuida y fallos a mitad de transacción

### Escenario planteado

> *"Vayamos al momento crítico: el usuario pulsa 'Pagar', nuestro servicio de reservas descuenta la consola en la base de datos y
> tiene que avisar por Kafka al orquestador de pedidos y al motor de pagos. En el milisegundo entre el `commit` en la base de
> datos y el envío a Kafka, el pod de Kubernetes se reinicia por un pico de memoria (`OOMKilled`). ¿Qué ocurre con esa unidad de
> stock y cómo diseñas el código en Spring Boot para que ese escenario sea imposible?"*

### Respuesta modelo

Si publicáramos directamente en Kafka desde el código Java tras guardar en la base de datos, sufriríamos el problema de la
**doble escritura**: la unidad quedaría descontada en la base de datos, pero el evento podría no llegar nunca a Kafka, dejando
el pedido huérfano.

Para que ese escenario sea imposible usamos el patrón **outbox transaccional + CDC (Change Data Capture)**:

1. **Persistencia atómica en una única transacción (`@Transactional`):**
   - En lugar de llamar a `kafkaTemplate.send()` desde el servicio, el evento se escribe en una tabla `outbox_events` **dentro de la
     misma transacción local** que descuenta `inventory_stock` y crea la fila en `stock_reservations`.

2. **Comportamiento determinista ante fallos:**
   - **Si el pod muere antes del `COMMIT`:** la base de datos revierte toda la transacción. No se descuenta el stock ni se guarda
     el evento. Consistencia total.
   - **Si el pod muere justo después del `COMMIT`:** el stock está descontado, y el evento ya está guardado de forma duradera en
     `outbox_events`.

3. **Publicación garantizada e idempotencia:**
   - Un conector **Debezium** lee el registro de transacciones de la base de datos de forma asíncrona y publica las filas del outbox
     en **Kafka** en cuanto el sistema vuelve a estar operativo.
   - CDC entrega *al menos una vez*, así que un reinicio puede reenviar un mensaje. Por eso todos los consumidores aplican **idempotencia
     estricta**: comprueban el `eventId` único en una tabla `processed_events` antes de ejecutar cualquier lógica de negocio.

---

## Pregunta 3: Liderazgo técnico, crisis en producción y operaciones

### Escenario planteado

> *"Ponte el sombrero de Tech Lead: el sistema ya está en producción. Es lunes de rebajas y te llama el Director de Operaciones muy
> enfadado: el sistema dice que hay stock en tienda, los clientes compran para recogida en 2 horas, pero al llegar a la tienda el
> personal no encuentra los artículos y estamos cancelando el 12 % de los pedidos. ¿Cómo diagnosticas qué está pasando en tiempo
> real, qué cambios técnicos y de proceso propones para frenar la sangría hoy mismo, y cómo organizas al equipo?"*

### Respuesta modelo

En una crisis operativa de este calibre, la prioridad absoluta no es buscar culpables ni refactorizar código, sino **detener la
ola de cancelaciones en menos de 30 minutos** y proteger la experiencia del cliente. Como Tech Lead, asumo la responsabilidad
ante Operaciones y actúo en cuatro frentes.

### 1. Plan de choque inmediato (0–30 min: frenar las cancelaciones hoy)

- **Subir el stock de seguridad en tienda:** aplicamos un umbral dinámico de visibilidad online. Si una tienda reporta 1 o 2
  unidades en SAP, la web debe mostrar el producto como agotado para recogida en tienda, y solo lo muestra si `stock >= 3`. El
  inventario físico minorista siempre sufre mermas (hurtos, productos dañados, artículos que pasean por la tienda en cestas de
  clientes, devoluciones sin procesar) que un margen de 1 o 2 unidades no absorbe.
- **Ajustar temporalmente la promesa de entrega:** cambiar "Recogida en 2 horas" por "Recogida hoy tras confirmación por SMS o
  email" en los centros con mayor tasa de incidencias, para que el cliente no se desplace antes de que el personal confirme el picking.

### 2. Diagnóstico en tiempo real (30–90 min: aislar la causa raíz)

- **Segmentar por tienda y SKU:** analizar si el 12 % ocurre de forma uniforme en toda la red (lo que apunta a un fallo técnico de
  sincronización) o se concentra en 4 o 5 centros concretos (lo que indica un problema operativo de escaneo o de cierre de caja en esas tiendas).
- **Auditar el retraso de consumo y los tiempos de integración:** revisar las métricas de Kafka y los conectores con SAP y las
  cajas para descartar retrasos en la ingesta de ventas físicas o de movimientos internos de almacén.
- **Reconstruir trazas de extremo a extremo:** tomar 10 pedidos cancelados y cruzar su línea temporal exacta (`stock en Redis ->
  stock en SAP -> última venta en TPV -> hora de compra web -> hora de picking`) para detectar si estamos exponiendo estados de SAP
  no aptos para la venta, como mercancía *en tránsito*, *en exposición* o *pendiente de devolución*.

### 3. Organización del equipo (*war room* estructurado)

Para evitar el caos de que todo el equipo toque producción a la vez, aplico un protocolo claro de incidentes:

- **Tech Lead como *Incident Commander* y escudo de negocio:** protejo al equipo del ruido externo y reporto cada 30 minutos al
  Director de Operaciones con datos objetivos de evolución.
- **Subequipo A (2 ingenieros, mitigación):** ajustan el umbral de stock de seguridad y verifican en producción que la proyección
  en Redis refleja el cambio sin afectar al almacén central.
- **Subequipo B (2 ingenieros, forense y datos):** analizan los logs de Kafka, el mapeo de estados de SAP y extraen las 10 trazas de auditoría.
- **Resto del equipo:** continúa con las tareas planificadas del sprint sin interrupciones.

### 4. Cierre y post-mortem (a partir del día siguiente)

- **Post-mortem sin culpables:** reunión conjunta de Tecnología, Operaciones y responsables de tienda para alinear el mapeo de
  estados de inventario de SAP.
- **Circuit breaker de negocio (automatizar la resiliencia):** una regla automática en el orquestador: si una tienda reporta dos
  faltantes consecutivos sobre un mismo SKU, el sistema pone esa referencia en cuarentena para recogida en ese centro hasta que un
  encargado valide el recuento físico desde su PDA. En este repositorio, el mismo efecto se consigue con la política de cuarentena
  y la petición de recuento cíclico (ver la [especificación funcional](especificacion-funcional.md), sección 6.1).

| Fase | Acción clave | Impacto esperado |
|---|---|---|
| 0–30 min (contención) | Subir el stock de seguridad a 3 unidades para el inventario de tienda. | Corte inmediato de las ventas sobre stock fantasma o en cestas. |
| 30–90 min (diagnóstico) | Trazar 10 pedidos fallidos y revisar el retraso TPV -> SAP -> Kafka. | Identificar si es un desfase técnico o estados mal mapeados en SAP. |
| Liderazgo | Rol de *Incident Commander* e informes cada 30 min a Operaciones. | Recuperar la confianza del negocio y evitar trabajo caótico bajo presión. |
| Post-incidente | *Circuit breaker* automático por tienda ante roturas consecutivas. | Protección autónoma del cliente sin depender de intervención manual. |
