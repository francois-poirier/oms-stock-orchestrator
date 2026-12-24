[English](../en/implementation-guide.md) · [Español](../es/guia-implementacion.md) · **Français**

# Guide d'implémentation

Comment les spécifications [fonctionnelle](specification-fonctionnelle.md) et [technique](specification-technique.md) ont été construites,
étape par étape. Chaque étape peut être testée avant de passer à la suivante.

## Commandes

```bash
mvn test      # tests unitaires, ArchUnit, tests de contrat et de nullabilité ; pas besoin de Docker
mvn verify    # plus les tests d'intégration, qui démarrent PostgreSQL, Kafka et Redis avec Testcontainers
```

Les tests d'intégration nécessitent un démon Docker. Le premier `mvn verify` télécharge les images des conteneurs.

## Étapes de construction

| # | Étape | Où | Vérifié par |
|---|---|---|---|
| 1 | Machine à états de la réservation, règle de l'ATP, états des sagas, événements. Java pur et immuable. | `oms-domain` | `ReservationTest` |
| 2 | Cas d'utilisation et ports. Les transactions sont un port, donc la couche ne dépend d'aucun framework. | `oms-application` | `ReservationUseCasesTest` avec des adaptateurs en mémoire qui annulent les changements |
| 3 | Schéma, des migrations V1 à V4. | `oms-bootstrap/.../db/migration` | tous les tests d'intégration |
| 4 | Adaptateurs PostgreSQL : instructions conditionnelles de stock, outbox, déduplication, sagas. | `infrastructure.persistence` | `ConcurrencyIT`, `QuarantineIT` |
| 5 | Sourcing : `local` (classement en SQL) ou `http` (timeouts, bulkhead, circuit breaker). | `infrastructure.sourcing` | `HttpSourcingAdapterTest`, `SourcingEnginePactTest` |
| 6 | API REST, problem details, scopes JWT, identifiants de corrélation. | `infrastructure.web` | `ReservationApiIT` |
| 7 | Consommateurs Kafka avec topics de nouvelle tentative et de messages en échec. | `infrastructure.messaging` | `IncomingEventTest`, `ConsumedEventContractTest`, `EventFlowIT` |
| 8 | Projection Redis avec écritures versionnées et reconstruction. | `infrastructure.redis` | `AvailabilityIT` |
| 9 | Tâches d'expiration, de délai maximal, de reprise des sagas et de reconstruction de la projection sous ShedLock. | `infrastructure.scheduling` | `MaintenanceJobsIT` |
| 10 | Règles d'architecture. | `HexagonalArchitectureTest` | `mvn test` |
| 11 | Connecteur Debezium de l'outbox. | `deploy/debezium` | exécution manuelle, voir ci-dessous |
| 12 | Expéditions et délai maximal d'allocation. | `ShipmentService`, `ReservationLifecycleService` | `ReservationUseCasesTest.Shipping`, `EventFlowIT`, `MaintenanceJobsIT` |
| 13 | Récupération des paiements tardifs. | `LatePaymentService` | `ReservationUseCasesTest.PayingLate`, `ConcurrencyIT` |
| 14 | Contrats : schémas JSON, AsyncAPI, Pact. | `contracts` | `PublishedEventContractTest`, `ConsumedEventContractTest`, `SourcingEnginePactTest` |

## Critères d'acceptation

| Critère | Tests |
|---|---|
| AC-01 Concurrence | `ConcurrencyIT.onlyOneBuyerGetsTheLastUnit`, `aHotSkuSellsExactlyItsStockAcrossCenters` |
| AC-02 Idempotence | `ConcurrencyIT.simultaneousRequestsWithOneKeyReserveOnce` |
| AC-03 Publication atomique | `ReservationApiIT.insufficientStockIsAProblemAndLeavesNothingBehind`, `EventFlowIT.theOutboxStoresACompleteEnvelope…` |
| AC-04 Expiration | `ConcurrencyIT.severalExpiryWorkersReleaseEachReservationOnce` |
| AC-05 Confirmation de paiement | `EventFlowIT.aRedeliveredPaymentConfirmsOnce`, `ConcurrencyIT.repeatedLatePaymentsReserveOnce` |
| AC-06 Manquant au picking | `EventFlowIT.aShortPickSurvivesTransientSourcingFailuresThroughRetryTopics` |
| AC-07 Reprise de la projection | `AvailabilityIT.rebuildsALostProjectionAndRanksCentersByProximity` |
| AC-08 Expédition | `EventFlowIT.aShipmentAndItsStockUpdateDeductOnceInAnyOrder` |
| AC-09 Paiement tardif | `ReservationUseCasesTest.PayingLate`, `ConcurrencyIT.paymentRacingExpirationHasOneWinner` |

Après chaque test d'intégration, `IntegrationTest` vérifie aussi que le stock réservé égale la somme des réservations actives.

## Décisions prises dans cette version

| Sujet | Décision | Où |
|---|---|---|
| Expédition | `ShipmentConfirmed` met fin à la retenue et décompte le stock une seule fois, guidé par `sourceVersion`. | `ShipmentService`, `JdbcInventoryAdapter.ship` |
| TTL d'allocation | 14 jours. Une ligne HARD sans expédition est libérée et escaladée. | `oms.reservation.hard-allocation-ttl` |
| Paiement tardif | Réserver de nouveau sur un checkout expiré ; escalader s'il n'y a plus de stock ; ne jamais réactiver un checkout annulé. | `LatePaymentService` |
| Manquant au picking | `BY_REMAINING_STOCK`, seuil 2. Inventaire tournant à chaque manquant. | `oms.reservation.quarantine-policy`, `quarantine-threshold` |
| Checkout multi-lignes | Tout ou rien, dans un seul centre. | `CreateReservationService` |
| Pannes du sourcing pendant la récupération | Jusqu'à 10 tentatives, puis escalade. | `oms.reservation.max-resourcing-attempts` |

## Écarts par rapport à la spécification

- Une ligne de réservation contient une seule ligne de SKU. Les lignes d'un checkout partagent `group_id`, que l'API appelle `reservationId`.
  Les événements portent `reservationId` et `lineId`. Les événements de réservation sont partitionnés par `lineId`.
- `stock_reservations` stocke la destination, car la réaffectation en a besoin.
- `AtpChanged` est un événement supplémentaire. Il porte l'ATP et la version de la ligne utilisées pour ordonner les mises à jour de la projection.
- `ShipmentConfirmed`, `ReservationFulfilled` et `CycleCountRequested` sont des événements supplémentaires.
- Redis stocke un hash par SKU, si bien qu'une requête de disponibilité nécessite une lecture et aucun parcours de clés.
- JDBC simple remplace JPA, car la conception repose sur du SQL conditionnel.
- Pas de Spring State Machine : les transitions sont un `switch` dans `ReservationStatus`.
- Les noms de tables et d'énumérations utilisent `snake_case` (`inventory_stock`).
- Le contrat du moteur de sourcing, les noms de topics et les données des événements consommés sont des propositions dans `contracts/`.

## Exécution en local

Le profil `local` désactive l'authentification et crée les topics. Il ne doit jamais être utilisé dans un autre environnement.

```bash
docker compose up -d --wait
mvn package -DskipTests
java -jar oms-bootstrap/target/oms-bootstrap-1.0.0-SNAPSHOT.jar --spring.profiles.active=local
curl -X POST -H 'Content-Type: application/json' -d @deploy/debezium/outbox-connector.json localhost:8083/connectors
```

Ajouter des lignes dans `fulfillment_centers`, puis envoyer des événements `PhysicalStockUpdated` au topic `inventory.source.events`.
`EventFlowIT` contient un exemple de chaque événement consommé.

Les autres environnements nécessitent `DB_*`, `REDIS_*`, `KAFKA_BOOTSTRAP_SERVERS` et `OAUTH_JWK_SET_URI`. Définir aussi
`SPRING_SECURITY_OAUTH2_RESOURCESERVER_JWT_ISSUER_URI` ; sinon, l'émetteur du jeton n'est pas vérifié.

## Vérifié de bout en bout

Dans un environnement local (PostgreSQL, Redis, Kafka et Debezium 3.3), une mise à jour de stock, une réservation, un paiement et un
manquant ont été exécutés contre l'application empaquetée. La réservation a été réaffectée de MADRID-01 à CENTRAL, et la disponibilité
a suivi les changements via la projection. Les flux d'expédition et de paiement tardif sont couverts par les tests d'intégration, mais
n'ont pas été rejoués dans cette exécution manuelle.

## Non implémenté

- Allocation partielle, expédition fractionnée et outils de rejeu des messages en échec.
- Nettoyage des tables `outbox_events`, `processed_events` et `idempotency_keys`.
- Manifestes Kubernetes, pipeline CI, documentation OpenAPI et tests de charge.
- Intégration avec Schema Registry et Pact Broker, et vérification du contrat côté fournisseur.
- Limites de débit et de taille des requêtes, supposées appliquées par la passerelle API.
- Injection de pannes pour les arrêts de Kafka, les pauses de CDC, les bascules de base de données et les arrêts de pods.
