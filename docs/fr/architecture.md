[English](../en/architecture.md) · [Español](../es/arquitectura.md) · **Français**

# Architecture — Orchestrateur de stock et de réservations OMS

Ce document explique la structure du système et les raisons de sa conception. Le comportement attendu figure dans la
[spécification fonctionnelle](specification-fonctionnelle.md) ; les règles détaillées, dans la [spécification technique](specification-technique.md).

## 1. Registres de décisions d'architecture (ADR)

### ADR-1 Architecture hexagonale, vérifiée par des tests

- **Structure :** `oms-domain`, `oms-application`, `oms-infrastructure`, `oms-bootstrap`, avec des dépendances vers l'intérieur.
- **Pourquoi :** les invariants (ATP, transitions d'états, décisions des sagas) restent du Java pur. Ils se testent sans Spring, et le framework peut changer sans les toucher.
- **Vérification :** `HexagonalArchitectureTest` (ArchUnit) s'exécute à chaque build. Une règle qui n'inspecte aucune classe échoue aussi.

### ADR-2 Java 25 et threads virtuels

- **Pourquoi :** les pics du checkout génèrent beaucoup d'appels bloquants (PostgreSQL, Redis, sourcing). Les threads virtuels évitent
  l'épuisement des threads de plateforme sans programmation réactive dans le code transactionnel.
- **Limite :** les threads virtuels n'ajoutent ni capacité de base de données ni capacité en aval. Pools, timeouts et bulkheads restent explicites.

### ADR-3 Starters Spring Boot 4.2 et nullabilité avec JSpecify

- **Pourquoi :** des starters ciblés gardent un classpath réduit. Les paquets `@NullMarked` de JSpecify, vérifiés par NullAway à la
  compilation, font de la nullabilité une partie du contrat entre couches.

### ADR-4 SQL conditionnel plutôt que verrous distribués

- **Pourquoi :** un invariant de stock est une seule instruction `UPDATE ... WHERE disponible >= quantité`. La base de données sérialise
  les écrivains concurrents sur la ligne, et aucun service de verrouillage ne peut tomber ou devenir un goulot d'étranglement.
- **Conséquence :** l'état de la ligne de stock est la seule autorité. Redis et Kafka ne décident jamais d'une allocation.

### ADR-5 Outbox transactionnel avec Debezium CDC

- **Pourquoi :** écrire dans la base puis publier dans Kafka en deux étapes peut perdre ou inventer des événements (le problème de la
  double écriture). Les événements sont écrits dans la transaction métier et publiés à partir du journal de transactions.
- **Protection :** le port d'outbox exige une transaction `MANDATORY`, et une règle ArchUnit interdit les producteurs Kafka directs.

### ADR-6 JDBC simple plutôt que JPA

- **Pourquoi :** la conception repose sur des instructions conditionnelles, des clauses `RETURNING` et l'ordre de `FOR UPDATE`. En SQL, elles
  sont plus claires et plus prévisibles qu'à travers un mapping objet qui les masque.
- **Compromis :** le code de mapping est écrit à la main. Les tests d'intégration le couvrent.

### ADR-7 Transitions en code, pas de framework de machine à états

- **Pourquoi :** le modèle compte sept états et une table de transitions fixe. Un `switch` dans `ReservationStatus` se teste de manière
  exhaustive et ne nécessite aucun framework.
- **Écarté :** Spring State Machine, que proposait la conception initiale ; il ajoute persistance et configuration sans bénéfice ici.

### ADR-8 Nouvelles tentatives non bloquantes et topics de messages en échec

- **Pourquoi :** un événement en échec ne doit pas bloquer sa partition. Les nouvelles tentatives passent par des topics dédiés avec backoff ;
  les événements épuisés ou invalides vont dans un topic de messages en échec avec l'exception enregistrée.

### ADR-9 Sagas pour le travail qui traverse plusieurs transactions

- **Pourquoi :** un manquant au picking ou un paiement tardif nécessitent un appel distant au sourcing entre leurs écritures en base.
  Garder une transaction ouverte pendant cet appel retiendrait des verrous de ligne pendant la latence réseau.
- **Forme :** chaque saga est une ligne persistée avec des états explicites. Un événement redélivré ou une tâche de récupération la reprend.

### ADR-10 Séparer la projection de disponibilité de l'autorité

- **Pourquoi :** la disponibilité se lit beaucoup plus qu'elle ne s'écrit. Un hash Redis par SKU, versionné, répond aux requêtes en un
  seul aller-retour et peut être jeté puis reconstruit à partir de la base.
- **Règle :** une entrée de projection n'est écrite que si sa version n'est pas antérieure à celle stockée.

## 2. Vue de contexte (C1)

![Contexte](../C1_Context.svg)

```mermaid
flowchart TB
    Customer["Client<br/>(web ou app)"]
    Associate["Personnel de magasin<br/>(PDA, caisse)"]
    Gateway["Passerelle API / BFF"]
    OMS["Orchestrateur de stock et de réservations OMS"]
    ERP["ERP / SAP<br/>stock physique de référence"]
    Payments["Passerelle de paiement"]
    WMS["Systèmes WMS et magasin<br/>picking, expéditions"]

    Customer -->|disponibilité, checkout| Gateway
    Associate -->|disponibilité, picking| Gateway
    Gateway -->|REST| OMS
    Payments -->|PaymentConfirmed, PaymentRejected| OMS
    WMS -->|ShortPickReported, ShipmentConfirmed| OMS
    ERP -->|PhysicalStockUpdated, InventoryAdjusted| OMS
    OMS -->|événements| WMS
```

Le OMS ne s'intègre pas directement avec SAP. Les événements d'inventaire arrivent par un topic dont l'équipe d'intégration de l'ERP est responsable.

## 3. Vue des conteneurs (C2)

![Conteneurs](../C2_Containers.svg)

```mermaid
flowchart TB
    Gateway["Passerelle API"]
    Kafka[("Apache Kafka")]
    Sourcing["Moteur de sourcing"]
    Redis[("Redis<br/>projection d'ATP")]
    DB[("PostgreSQL<br/>stock, réservations, outbox, sagas")]
    Debezium["Connecteur Debezium<br/>Kafka Connect"]

    subgraph OMS ["Application OMS (un déploiement Spring Boot)"]
        API["API REST<br/>réservations, disponibilité"]
        Consumers["Consommateurs d'événements<br/>paiements, exécution, inventaire"]
        Core["Cas d'utilisation<br/>réservations, sagas, projection"]
        Jobs["Tâches planifiées<br/>ShedLock"]
    end

    Gateway --> API
    API --> Core
    Consumers --> Core
    Jobs --> Core
    Core -->|SQL conditionnel en transactions courtes| DB
    Core -->|HTTP avec timeouts| Sourcing
    Core -->|écritures versionnées| Redis
    API -->|lectures| Redis
    DB -->|WAL, lignes d'outbox commitées| Debezium
    Debezium --> Kafka
    Kafka --> Consumers
```

Deux différences par rapport à la conception initiale :

- Il n'y a pas d'application Kafka Streams séparée. La projection d'ATP est mise à jour par un listener à l'intérieur du OMS, à
  partir des événements `AtpChanged` que le OMS écrit lui-même. La logique de version de la projection est ainsi à un seul endroit.
- La disponibilité est servie par le même déploiement que le reste de l'API. La conception initiale était réactive (WebFlux). Voir ADR-2
  pour le choix des E/S bloquantes sur threads virtuels.

L'adaptateur anticorruption pour les systèmes legacy, SAP et WMS de la première conception ne fait pas partie de ce dépôt. Les contrats
de ces systèmes sont définis dans `contracts/` et doivent être implémentés par les équipes d'intégration qui en sont propriétaires.

## 4. Vue des composants (C3)

```mermaid
flowchart TB
    subgraph Inbound ["Adaptateurs d'entrée"]
        Rest["ReservationController<br/>AvailabilityController"]
        Listeners["Listeners Kafka<br/>paiements, exécution, inventaire, ATP"]
        Scheduler["MaintenanceJobs"]
    end

    subgraph Core ["Services d'application"]
        Create["CreateReservationService"]
        Lifecycle["ReservationLifecycleService<br/>confirmer, rejeter, annuler, expirer, dépasser"]
        Shipments["ShipmentService"]
        ShortPick["ShortPickService"]
        Late["LatePaymentService"]
        Inventory["InventoryService"]
        Availability["AvailabilityService"]
    end

    subgraph Outbound ["Adaptateurs de sortie"]
        Tx["TransactionAdapter"]
        Stock["JdbcInventoryAdapter<br/>instructions conditionnelles"]
        Repo["JdbcReservationRepository"]
        Sagas["JdbcSagaRepository<br/>JdbcLatePaymentSagaRepository"]
        Outbox["JdbcOutboxAdapter<br/>transaction MANDATORY"]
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

Chaque service reçoit ses ports de sortie par le constructeur. Rien dans ce diagramme ne dépend d'une classe de service de la couche
d'infrastructure (vérifié par ArchUnit).

## 5. Vue du code (C4 niveau 4)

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

## 6. Décision sur la quarantaine

La quarantaine sur manquant est une politique, pas une constante. L'instruction de stock reçoit le seuil en dessous duquel tout le
solde est bloqué, et le calcule dans la même mise à jour de la ligne :

```text
vendable après = physique - réservée + quantité en échec - quarantaine - stock de sécurité - unités manquantes
bloquer le solde quand vendable après <= blockAtOrBelow
```

`BLOCK_ALL` passe une valeur qui bloque toujours, `MISSING_UNITS` une valeur qui ne bloque jamais, et `BY_REMAINING_STOCK` utilise
le seuil configuré (2). `QuarantineIT` vérifie chaque cas contre PostgreSQL.

## 7. Règles de dépendance des modules

| Depuis | Peut dépendre de |
|---|---|
| `oms-domain` | bibliothèque standard Java et JSpecify |
| `oms-application` | `oms-domain`, bibliothèque standard Java, JSpecify |
| `oms-infrastructure` | `oms-application`, Spring, JDBC, Kafka, Redis, Resilience4j, Micrometer |
| `oms-bootstrap` | `oms-infrastructure` et tout ce dont il a besoin à l'exécution |

Les paquets de `oms-infrastructure` ne dépendent pas les uns des autres (`persistence`, `redis`, `sourcing`, `messaging`, `web`,
`scheduling`, `observability`), sauf via des utilitaires partagés au sein du même adaptateur.

## 8. Sources des diagrammes

- Le modèle Structurizr dans [`docs/oms-stock-orchestrator.dsl`](../oms-stock-orchestrator.dsl) et les exports SVG de `docs/`
  décrivent la **première** conception (Kafka Streams, WebFlux, Oracle, libellés en espagnol). Ils sont conservés comme référence et doivent
  être régénérés à partir du modèle de ce document avant d'être utilisés dans une revue.
- Les diagrammes Mermaid de cette page décrivent l'implémentation actuelle.
