[English](../en/sequence-diagrams.md) · [Español](../es/diagramas-de-secuencia.md) · **Français**

# Diagrammes de séquence — flux critiques

Chaque diagramme montre les interactions entre l'API, le OMS, PostgreSQL, Kafka et d'autres systèmes. Les règles qui les sous-tendent
figurent dans la [spécification fonctionnelle](specification-fonctionnelle.md) et la [spécification technique](specification-technique.md).
Les diagrammes sont écrits en Mermaid et s'affichent sur GitHub, GitLab et la plupart des visualiseurs Markdown.

| # | Flux | Couvre |
|---|---|---|
| 1 | Checkout, paiement et picking | SOFT → HARD, outbox, projection d'ATP |
| 2 | Manquant au picking et réaffectation | Saga, quarantaine, inventaire tournant |
| 3 | Checkout abandonné | Lot d'expiration avec verrou de cluster |
| 4 | Paiement tardif | Récupération par sourcing ou escalade |
| 5 | Expédition et délai maximal d'allocation | FULFILLED, décompte unique, filet de sécurité |

---

## 1. Checkout, paiement et picking

```mermaid
sequenceDiagram
    autonumber
    actor Customer as Client (web ou app)
    participant GW as Passerelle API
    participant Src as Moteur de sourcing
    participant OMS as OMS
    participant DB as PostgreSQL
    participant CDC as Debezium
    participant K as Kafka
    participant R as Redis
    participant Pay as Passerelle de paiement
    participant WMS as WMS

    Note over Customer, R: Phase 1 - réservation SOFT au checkout
    Customer->>GW: POST /api/v1/reservations (SKU, code postal, quantité)
    GW->>OMS: créer la réservation (Idempotency-Key)
    OMS->>Src: meilleurs centres pour le SKU et la destination
    Src-->>OMS: MADRID-01 en premier
    Note right of OMS: Transaction locale
    OMS->>DB: UPDATE inventory_stock avec reserved_qty + quantité WHERE ATP >= quantité
    DB-->>OMS: une ligne mise à jour
    OMS->>DB: INSERT stock_reservations (SOFT, expire dans 15 min)
    OMS->>DB: INSERT outbox (StockReserved, AtpChanged)
    OMS->>DB: INSERT résultat d'idempotence, COMMIT
    OMS-->>GW: 201 Created avec reservationId et expiresAt
    GW-->>Customer: stock retenu, passer au paiement

    Note over DB, R: Propagation (CQRS)
    DB-->>CDC: lignes d'outbox commitées depuis le WAL
    CDC->>K: publier StockReserved et AtpChanged
    K->>OMS: le listener de projection consomme AtpChanged
    OMS->>R: écrire l'ATP si la version est plus récente

    Note over Customer, WMS: Phase 2 - paiement et picking
    Customer->>Pay: paie
    Pay->>K: PaymentConfirmed (eventId, orderId)
    K->>OMS: consommer PaymentConfirmed
    Note right of OMS: Transaction locale
    OMS->>DB: INSERT processed_events (eventId), contrôle de doublon
    OMS->>DB: SELECT ... FOR UPDATE des lignes du checkout
    OMS->>DB: UPDATE lignes SET état HARD, expires_at NULL
    OMS->>DB: INSERT outbox (ReservationConfirmed, OrderReadyForPicking), COMMIT
    DB-->>CDC: lignes commitées
    CDC->>K: publier dans oms.order.events
    K->>WMS: ordre de picking pour MADRID-01
```

## 2. Manquant au picking et réaffectation

```mermaid
sequenceDiagram
    autonumber
    participant PDA as Personnel de magasin (PDA)
    participant WMS as WMS ou adaptateur de magasin
    participant K as Kafka
    participant OMS as OMS
    participant DB as PostgreSQL
    participant Src as Moteur de sourcing

    PDA->>WMS: manquant sur la commande, SKU, MADRID-01, 1 unité non trouvée
    WMS->>K: ShortPickReported (eventId, orderId, SKU, centerId)
    K->>OMS: consommer (topics de nouvelle tentative en cas d'échec transitoire)

    Note right of OMS: Transaction A - compenser le centre en échec
    OMS->>DB: INSERT processed_events, contrôle de doublon
    OMS->>DB: verrouiller les lignes de la commande pour ce SKU dans MADRID-01
    OMS->>DB: ligne HARD vers CANCELLED_SHORT_PICK
    OMS->>DB: quarantaine selon la politique, libérer les unités réservées
    OMS->>DB: INSERT fulfillment_sagas (RESOURCING), l'identifiant de l'événement est celui de la saga
    OMS->>DB: INSERT outbox (StockReleased, AtpChanged, CycleCountRequested), COMMIT

    Note over OMS, Src: Hors de toute transaction
    OMS->>Src: candidats pour le SKU, en excluant MADRID-01
    alt Le sourcing répond avec un centre
        Src-->>OMS: ENTREPOT-CENTRAL

        Note right of OMS: Transaction B - remplacement
        OMS->>DB: verrouiller la saga, toujours en RESOURCING
        OMS->>DB: réserver dans ENTREPOT-CENTRAL, mise à jour atomique
        OMS->>DB: INSERT nouvelle ligne HARD liée à la ligne en échec
        OMS->>DB: saga vers REASSIGNED, INSERT outbox (OrderReassigned, AtpChanged), COMMIT
        DB-->>K: via CDC, OrderReassigned vers oms.order.events
        K->>WMS: nouvel ordre de picking dans ENTREPOT-CENTRAL
    else Le sourcing ne répond pas
        Src-->>OMS: indisponible
        OMS->>DB: compteur de tentatives +1, la saga reste en RESOURCING
        Note over OMS: la redélivrance ou la tâche de reprise réessaie
    else Aucun centre n'a de stock
        Src-->>OMS: liste vide
        OMS->>DB: saga vers FAILED, INSERT outbox (FulfillmentException NO_ALTERNATIVE_CENTER)
        DB-->>K: via CDC, exception pour traitement manuel ou annulation
    end
```

## 3. Checkout abandonné

```mermaid
sequenceDiagram
    autonumber
    participant Job as Tâche d'expiration (toutes les 30 s)
    participant Lock as Table ShedLock
    participant DB as PostgreSQL
    participant CDC as Debezium
    participant K as Kafka
    participant R as Redis

    Job->>Lock: acquérir releaseExpiredSoftReservations
    Lock-->>Job: acquis (les autres pods ignorent cette exécution)
    Job->>DB: SELECT lignes SOFT avec expires_at antérieur à maintenant, LIMIT 500
    DB-->>Job: 45 checkouts

    loop chaque checkout, dans sa propre transaction
        Job->>DB: verrouiller les lignes du checkout
        Job->>DB: revérifier SOFT et l'échéance sous verrou
        Job->>DB: lignes vers EXPIRED, reserved_qty - quantité
        Job->>DB: INSERT outbox (StockReleased, AtpChanged), COMMIT
    end

    DB-->>CDC: lignes commitées
    CDC->>K: StockReleased et AtpChanged
    K->>R: le listener de projection écrit l'ATP récupéré
```

## 4. Paiement tardif

```mermaid
sequenceDiagram
    autonumber
    participant Pay as Passerelle de paiement
    participant K as Kafka
    participant OMS as OMS
    participant DB as PostgreSQL
    participant Src as Moteur de sourcing

    Note over Pay, DB: Le checkout a expiré il y a 16 minutes
    Pay->>K: PaymentConfirmed (orderId, paymentId)
    K->>OMS: consommer

    alt Le checkout est en SOFT ou HARD (le paiement arrive à temps)
        OMS->>DB: confirmer comme dans le diagramme 1
    else Toutes les lignes sont EXPIRED (paiement tardif)
        Note right of OMS: Transaction 1
        OMS->>DB: enregistrer l'événement, verrouiller les lignes
        OMS->>DB: INSERT late_payment_sagas (RESERVING)
        OMS->>DB: COMMIT
        OMS->>Src: candidats, en commençant par le centre d'origine
        Note right of OMS: Transaction 2
        OMS->>DB: verrouiller la saga, réserver chaque ligne dans le centre choisi
        OMS->>DB: insérer les lignes HARD liées aux lignes expirées
        OMS->>DB: saga vers RESERVED, INSERT outbox (ReservationConfirmed, OrderReadyForPicking), COMMIT
    else Toutes les lignes sont CANCELLED
        OMS->>DB: INSERT outbox (FulfillmentException LATE_PAYMENT)
        Note over OMS: rien n'est réservé ; quelqu'un décide du remboursement
    end

    alt Aucun centre n'a de stock
        OMS->>DB: saga vers FAILED, INSERT outbox (FulfillmentException LATE_PAYMENT_OOS)
        Note over OMS: flux de remboursement ou réservation en attente
    end
```

## 5. Expédition et délai maximal d'allocation

```mermaid
sequenceDiagram
    autonumber
    participant WMS as WMS ou magasin
    participant ERP as Flux d'inventaire de l'ERP
    participant K as Kafka
    participant OMS as OMS
    participant DB as PostgreSQL
    participant Job as Tâche de délai maximal (toutes les heures)

    par Expédition notifiée
        WMS->>K: ShipmentConfirmed (orderId, SKU, quantité, sourceVersion 2)
        K->>OMS: consommer
        OMS->>DB: verrouiller les lignes, ligne HARD vers FULFILLED
        OMS->>DB: UPDATE reserved_qty - qté, physical_qty - qté seulement si la version stockée est antérieure à 2
        OMS->>DB: INSERT outbox (ReservationFulfilled, AtpChanged), COMMIT
    and Instantané de stock de l'ERP
        ERP->>K: PhysicalStockUpdated (physical, sourceVersion 2)
        K->>OMS: consommer
        OMS->>DB: UPDATE physical_qty seulement si la version stockée est antérieure à 2
        Note over OMS, DB: quel que soit l'ordre d'arrivée, les unités ne sont décomptées qu'une fois
    end

    Note over Job, DB: Filet de sécurité, pour les expéditions qui n'arrivent jamais
    Job->>DB: SELECT lignes HARD non mises à jour depuis 14 jours
    loop chaque checkout
        Job->>DB: lignes vers ALLOCATION_TIMED_OUT, libérer les unités réservées
        Job->>DB: INSERT outbox (StockReleased ALLOCATION_TIMEOUT, FulfillmentException ALLOCATION_TIMEOUT)
    end
```
