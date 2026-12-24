workspace "Orquestador de Reservas y Stock (OMS)" "Arquitectura Omnicanal Java / Spring Boot / Kafka" {

    model {
        # Actores
        customer = person "Cliente Omnicanal" "Compra o consulta disponibilidad desde Web o App móvil."
        storeAssociate = person "Personal de Tienda" "Consulta stock, vende en TPV y realiza picking mediante PDA."

        # Sistemas Externos
        sapErp = softwareSystem "SAP ERP / Core" "Sistema maestro contable, recepción de mercancía y stock físico." "External"
        paymentGateway = softwareSystem "Pasarela de Pagos" "Autoriza y captura los cobros de los pedidos." "External"
        wmsSystem = softwareSystem "WMS / Gestión de Almacenes" "Gestiona la preparación de pedidos (picking) en almacenes y tiendas." "External"

        # Sistema Principal
        omsSystem = softwareSystem "Orquestador de Reservas y Stock (OMS)" "Gestiona disponibilidad en tiempo real, bloqueos de stock, enrutamiento inteligente y ciclo de vida de pedidos." {

            # Nivel 2: Contenedores
            apiGateway = container "API Gateway / BFF" "Enruta peticiones, gestiona autenticación y rate limiting." "Spring Cloud Gateway"

            availabilityApi = container "Availability Read API" "Sirve consultas de stock en tiempo real (< 30ms)." "Java 21 / Spring WebFlux"
            redisCluster = container "Redis Cluster (Proyección ATP)" "Almacena el Available-to-Promise desnormalizado por SKU y Centro." "Redis" "Database"

            inventoryStreams = container "Inventory & ATP Processor" "Calcula ATP en tiempo real cruzando stock físico y reservas." "Java 21 / Kafka Streams"
            kafkaBus = container "Apache Kafka" "Bus de eventos distribuido (stock, reservas, pedidos, fulfillment)." "Apache Kafka" "Queue"

            orderOrchestrator = container "Order & Reservation Orchestrator" "Núcleo transaccional: reservas atómicas, máquina de estados (Saga) y Outbox." "Java 21 / Spring Boot 3" {

                # Nivel 3: Componentes internos del Orquestador
                restController = component "Reservation REST Controller" "Expone endpoints síncronos para bloqueo temporal (SOFT) en checkout." "Spring Web MVC"
                kafkaConsumers = component "Idempotent Event Consumers" "Consume eventos de pago y picking con control de duplicados y DLT." "Spring Kafka (@RetryableTopic)"
                expiryScheduler = component "Reservation Expiry Job" "Libera reservas SOFT caducadas tras TTL." "Spring Scheduler + ShedLock"

                sagaCoordinator = component "Saga State Machine Coordinator" "Orquesta estados del pedido y dispara compensaciones ante fallos." "Spring State Machine"
                atomicStockManager = component "Atomic Stock Manager" "Ejecuta descuentos y liberaciones atómicas sin bloqueos distribuidos." "Spring Service"
                sourcingClient = component "Sourcing & Re-routing Client" "Solicita asignación óptima de centro o reasignación ante Short Pick." "Spring RestClient"
                outboxPublisher = component "Transactional Outbox Writer" "Persiste eventos de dominio en tabla Outbox dentro de la transacción ACID." "Spring Data JPA"
            }

            sourcingEngine = container "Sourcing & Routing Engine" "Decide el mejor centro/almacén según proximidad, coste y carga operativa." "Java 21 / Spring Boot"
            omsDatabase = container "OMS Transactional DB" "Almacena inventario, reservas individuales, tabla Outbox e idempotencia." "PostgreSQL / Oracle" "Database"
            cdcConnector = container "Debezium CDC" "Captura inserciones en tabla Outbox y las publica en Kafka." "Kafka Connect / Debezium"
            legacyAdapter = container "Legacy / SAP / WMS Adapter" "Capa anticorrupción con backpressure para proteger SAP y WMS." "Java 21 / Spring Boot"
        }

        # Relaciones Nivel 1 (Contexto)
        customer -> omsSystem "Consulta disponibilidad y realiza reservas/compras" "HTTPS"
        storeAssociate -> omsSystem "Consulta stock y confirma picking en tienda" "HTTPS"
        omsSystem -> paymentGateway "Verifica confirmación de cobro" "Eventos / HTTPS"
        omsSystem -> sapErp "Sincroniza movimientos de stock y consolida pedidos (rate-limited)" "Kafka / RFC / REST"
        omsSystem -> wmsSystem "Envía órdenes de preparación y recibe incidencias (Short Pick)" "Kafka / REST"

        # Relaciones Nivel 2 (Contenedores)
        customer -> apiGateway "Peticiones Web / App" "HTTPS / JSON"
        storeAssociate -> apiGateway "Peticiones PDA / TPV" "HTTPS / JSON"
        apiGateway -> availabilityApi "Consulta disponibilidad (Lecturas)" "REST"
        apiGateway -> orderOrchestrator "Crea reserva temporal en checkout (Escrituras)" "REST"

        availabilityApi -> redisCluster "Lee proyección ATP (< 30ms)" "RESP"
        inventoryStreams -> redisCluster "Actualiza proyección ATP en tiempo real" "RESP"
        kafkaBus -> inventoryStreams "Consume eventos de stock y reservas" "Kafka Protocol"

        orderOrchestrator -> sourcingEngine "Solicita centro óptimo / reasignación" "REST / gRPC"
        orderOrchestrator -> omsDatabase "Lee/escribe stock, reservas y Outbox" "JDBC (@Transactional)"
        omsDatabase -> cdcConnector "Lee transaction log (tabla outbox_events)" "WAL / LogMiner"
        cdcConnector -> kafkaBus "Publica eventos garantizados" "Kafka Protocol"
        kafkaBus -> orderOrchestrator "Consume eventos de pago y picking" "Kafka Protocol"

        kafkaBus -> legacyAdapter "Consume pedidos confirmados con backpressure" "Kafka Protocol"
        legacyAdapter -> sapErp "Inyecta pedidos a ritmo controlado" "RFC / REST"
        sapErp -> legacyAdapter "Notifica movimientos físicos y TPV" "Eventos / Batch"
        legacyAdapter -> kafkaBus "Publica movimientos físicos de stock" "Kafka Protocol"
        legacyAdapter -> wmsSystem "Envía órdenes de picking y recibe Short Picks" "REST / Mensajería"

        # Relaciones Nivel 3 (Componentes)
        apiGateway -> restController "POST /api/v1/reservations" "REST"
        kafkaBus -> kafkaConsumers "Eventos payments.confirmed / fulfillment.wms" "Kafka"
        restController -> sagaCoordinator "Inicia flujo de reserva"
        kafkaConsumers -> sagaCoordinator "Notifica cambio de estado externo"
        expiryScheduler -> sagaCoordinator "Dispara compensación por TTL expirado"

        sagaCoordinator -> atomicStockManager "Solicita descuento/liberación atómica"
        sagaCoordinator -> sourcingClient "Solicita asignación o re-sourcing"
        sagaCoordinator -> outboxPublisher "Registra evento de dominio"

        sourcingClient -> sourcingEngine "Evalúa reglas de asignación" "REST"
        atomicStockManager -> omsDatabase "UPDATE atómico condicional" "JDBC"
        outboxPublisher -> omsDatabase "INSERT en outbox_events" "JDBC"
    }

    views {
        systemContext omsSystem "C1_Context" {
            include *
            autoLayout
        }

        container omsSystem "C2_Containers" {
            include *
            autoLayout
        }

        component orderOrchestrator "C3_Components_Orchestrator" {
            include *
            autoLayout
        }

        styles {
            element "External" {
                background #999999
                color #ffffff
            }
            element "Database" {
                shape Cylinder
            }
            element "Queue" {
                shape Pipe
            }
        }
    }
}