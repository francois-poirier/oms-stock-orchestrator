[English](../en/functional-specification.md) · [Español](../es/especificacion-funcional.md) · **Français**

# Spécification fonctionnelle — Orchestrateur de stock et de réservations OMS

| | |
|---|---|
| Version | 1.1 (alignée sur l'implémentation ; le brouillon 1.0 est dans l'historique git) |
| Public | Product owners, analystes métier, architectes, développeurs, QA, exploitation |
| Documents liés | [Spécification technique](specification-technique.md) · [Architecture](architecture.md) · [Diagrammes de séquence](diagrammes-de-sequence.md) |

## 1. Objet

L'Orchestrateur de stock et de réservations OMS fournit une disponibilité de stock en temps réel, empêche de vendre plus que le
stock réel, retient du stock pendant le checkout et coordonne l'exécution des commandes entre magasins et entrepôts. Il est le
service de référence pour l'état des réservations. Il publie des événements de stock et de commandes pour les systèmes aval.

### 1.1 Objectifs

- Exposer l'Available-to-Promise (ATP) réel aux canaux digitaux et aux magasins.
- Éviter de vendre plus que le stock disponible, même sous forte concurrence.
- Retenir temporairement du stock pendant le checkout.
- Transformer une retenue temporaire en réservation définitive après paiement.
- Libérer automatiquement les retenues abandonnées ou expirées.
- Se rétablir des écarts physiques de stock en réaffectant la commande à un autre centre.
- Garder Web, App, caisse, WMS et ERP synchronisés par événements.
- Conserver une traçabilité complète de chaque changement de réservation et de stock.

### 1.2 Périmètre

**Dans le périmètre :** consultations d'ATP par SKU et centre d'exécution ; sélection d'un centre éligible ; réservations
SOFT et leur confirmation en HARD ; expiration, annulation et expédition ; traitement des événements de paiement ; manquants
au picking (short pick) ; mise en quarantaine de stock non fiable ; réaffectation de centre (re-sourcing) ; publication
d'événements par un outbox transactionnel ; consommation idempotente ; gestion des messages en échec (dead letters).

**Hors périmètre :** autorisation et encaissement du paiement ; exécution du picking ; gestion de l'inventaire physique dans
l'ERP ou le WMS ; authentification des clients ; prix, promotions et taxes ; planification des livraisons et dernier kilomètre ;
interface utilisateur du checkout ; comptabilisation financière dans l'ERP.

### 1.3 Acteurs et systèmes externes

| Acteur ou système | Responsabilité |
|---|---|
| Client | Consulte la disponibilité et lance le checkout via le Web ou l'App. |
| Personnel de magasin | Consulte le stock, vend en caisse et réalise le picking avec un PDA. |
| Passerelle API / BFF | Authentifie, limite le débit et route les requêtes synchrones. |
| Moteur de sourcing | Choisit le meilleur centre d'exécution éligible. |
| Passerelle de paiement | Autorise les paiements et publie leur résultat. |
| Systèmes WMS et magasin | Exécutent le picking et signalent les manquants et les expéditions. |
| ERP (SAP) | Tient le stock physique de référence et les ajustements d'inventaire. |
| Kafka | Transporte les événements d'inventaire, de réservations, de paiements et d'exécution. |
| Redis | Sert les projections d'ATP à faible latence. |
| PostgreSQL | Stocke le stock, les réservations, les lignes d'outbox, les clés de déduplication et les sagas. |

## 2. Concepts de base

**Stock physique** : quantité enregistrée pour un SKU dans un centre.

**Available-to-Promise (ATP)** : ce qui peut être vendu, sauf si une politique plus spécifique s'applique :

```text
ATP = quantité physique - quantité réservée - quantité en quarantaine - stock de sécurité     (jamais négatif)
```

Une réservation n'est acceptée que si PostgreSQL confirme un ATP suffisant. Redis est un modèle de lecture et ne décide jamais
d'une réservation.

**Réservation.** Un checkout (panier ou commande) peut contenir plusieurs lignes de SKU. Chaque ligne est une ligne de
réservation dans un centre. Toutes les lignes d'un checkout partagent un **groupe de réservation**, identifié par le
`reservationId` exposé par l'API. Chaque ligne a aussi son propre `lineId`.

**États d'une réservation**

| État | Signification |
|---|---|
| SOFT | Retenue temporaire du checkout, avec date d'expiration. |
| HARD | Confirmée après paiement. Retient le stock jusqu'à l'expédition, l'annulation ou le délai maximal d'allocation. |
| EXPIRED | Retenue SOFT libérée à l'expiration de son TTL. |
| CANCELLED | Annulée avant exécution (demande explicite ou rejet du paiement). |
| CANCELLED_SHORT_PICK | Ligne HARD invalidée parce que l'article n'a pas été trouvé dans son centre. |
| FULFILLED | La marchandise a quitté le centre ; la retenue est consommée par l'expédition. |
| ALLOCATION_TIMED_OUT | Ligne HARD sans expédition notifiée dans le délai d'allocation, libérée par le filet de sécurité. |

Transitions :

```text
SOFT -> HARD | EXPIRED | CANCELLED
HARD -> FULFILLED | CANCELLED | CANCELLED_SHORT_PICK | ALLOCATION_TIMED_OUT
CANCELLED_SHORT_PICK -> (une nouvelle ligne HARD dans un autre centre)
```

Les états terminaux ne reviennent jamais à un état actif. La réaffectation crée une nouvelle ligne ; elle ne réactive jamais
la ligne en échec.

## 3. Règles métier

| ID | Règle |
|---|---|
| BR-001 | PostgreSQL fait autorité pour accepter une réservation. |
| BR-002 | L'ATP Redis est un modèle de lecture à cohérence éventuelle. |
| BR-003 | Le stock réservé ne devient jamais négatif. |
| BR-004 | Une réservation réussie a son événement d'outbox commité. |
| BR-005 | Une réservation libérée rend exactement la quantité allouée. |
| BR-006 | Les réservations SOFT expirent selon leur TTL. Les HARD n'expirent pas, sauf par le délai maximal d'allocation (BR-016). |
| BR-007 | Une réservation HARD n'a pas de date d'expiration du checkout. Elle se termine par une expédition, une annulation, un manquant ou le délai maximal d'allocation. |
| BR-008 | Les états terminaux sont immuables. |
| BR-009 | Un centre en échec est exclu de la réaffectation immédiate. |
| BR-010 | Le stock en quarantaine ne fait pas partie de l'ATP. |
| BR-011 | Les commandes ou événements en double ne dupliquent jamais un changement d'inventaire. |
| BR-012 | L'heure de la base de données fait référence pour l'expiration. |
| BR-013 | Chaque changement de stock est attribuable à une commande, un événement, une réservation ou une réconciliation. |
| BR-014 | Le SKU, le centre et la quantité d'une ligne ne changent pas après sa création. |
| BR-015 | Aucune projection asynchrone n'écrase une version d'inventaire faisant autorité et plus récente. |
| BR-016 | Une réservation confirmée qui n'est jamais notifiée comme expédiée est libérée après le TTL d'allocation (14 jours par défaut) et escaladée. |
| BR-017 | Un paiement ne réactive jamais un checkout annulé ; le paiement est escaladé pour décision. |
| BR-018 | Une expédition réduit à la fois le stock réservé et le stock physique, une seule fois par sortie de marchandise. |

## 4. Exigences fonctionnelles

Les identifiants d'exigence sont stables. Les exigences modifiées pendant l'implémentation sont marquées *(revisé)* ;
les nouvelles, *(nouveau)*.

### 4.1 Disponibilité

- **FR-AVL-001** Le système renvoie l'ATP d'un SKU dans un ou plusieurs centres éligibles.
- **FR-AVL-002** La disponibilité accepte un code postal de destination, qui classe les centres par proximité.
- **FR-AVL-003** Les réponses incluent la date de la projection (`asOf`).
- **FR-AVL-004** L'API de lecture ne considère vendable que le stock non mis en quarantaine.
- **FR-AVL-005** Une projection périmée ou indisponible n'autorise jamais une réservation.
- **FR-AVL-006** Les projections peuvent être reconstruites à partir du stock faisant autorité.
- **FR-AVL-007** *(nouveau)* Si un SKU existe mais que sa projection n'a pas de données, l'API répond « temporairement indisponible » (503) ; elle ne répond ni « SKU inconnu » ni « épuisé ».

### 4.2 Sourcing

- **FR-SRC-001** L'orchestrateur demande le meilleur centre pour le SKU, la quantité et la destination.
- **FR-SRC-002** Le sourcing tient compte de l'éligibilité du stock, de l'état du centre, de la capacité d'exécution et des centres exclus.
- **FR-SRC-003** La réaffectation exclut le centre où le manquant s'est produit.
- **FR-SRC-004** Si le centre choisi perd son stock avant la réservation, un autre centre éligible peut être essayé.
- **FR-SRC-005** Si aucun centre ne peut servir la demande, le résultat est une réponse explicite de rupture.

### 4.3 Réservation temporaire (checkout)

- **FR-RSV-001** Une demande de réservation contient au minimum le SKU, la quantité, la référence du panier ou de la commande et la destination.
- **FR-RSV-002** Une réservation n'aboutit que si une instruction de base de données atomique confirme un ATP suffisant.
- **FR-RSV-003** Un checkout réussi crée des lignes SOFT.
- **FR-RSV-004** Une ligne SOFT a un TTL configurable, de 15 minutes par défaut.
- **FR-RSV-005** La réponse contient l'identifiant de réservation, le centre, l'état, les lignes et la date d'expiration.
- **FR-RSV-006** Chaque réservation et ses événements d'outbox sont commités dans une seule transaction.
- **FR-RSV-007** Les demandes concurrentes ne font jamais descendre le stock disponible sous zéro.
- **FR-RSV-008** Les demandes répétées avec la même clé d'idempotence n'allouent jamais le stock deux fois.
- **FR-RSV-009** Les quantités nulles ou négatives sont rejetées.
- **FR-RSV-010** *(revisé)* Un checkout multi-lignes est tout ou rien et est affecté à un seul centre. L'allocation partielle n'est pas prise en charge.

### 4.4 Confirmation de paiement

- **FR-PAY-001** Le système consomme les événements `PaymentConfirmed`.
- **FR-PAY-002** Chaque événement n'a d'effet qu'une seule fois, même s'il est livré plusieurs fois.
- **FR-PAY-003** Une confirmation valide fait passer en HARD les lignes SOFT actives du checkout.
- **FR-PAY-004** La confirmation supprime la date d'expiration.
- **FR-PAY-005** Le changement d'état et l'événement `OrderReadyForPicking` sont commités dans une seule transaction.
- **FR-PAY-006** Confirmer une commande déjà HARD (ou ayant déjà subi un manquant ou une expédition) est un succès idempotent.
- **FR-PAY-007** *(revisé)* Un paiement reçu après l'expiration ne réserve pas le stock en silence ; il déclenche la récupération de paiement tardif (FR-PAY-008).
- **FR-PAY-008** *(revisé)* Récupération de paiement tardif : si le checkout a expiré, le stock est réservé de nouveau, d'abord dans le centre d'origine, puis dans un autre centre proposé par le sourcing. S'il ne reste plus de stock, la commande est escaladée avec le motif `LATE_PAYMENT_OOS`, pour un remboursement ou une réservation en attente. La récupération est réessayée jusqu'au succès ou jusqu'à épuisement des tentatives.
- **FR-PAY-009** Un événement `PaymentRejected` libère les lignes SOFT actives.
- **FR-PAY-010** *(nouveau)* Un paiement pour un checkout annulé est escaladé avec le motif `LATE_PAYMENT` et ne réserve jamais de stock (BR-017).

### 4.5 Expiration et libération

- **FR-EXP-001** Les lignes SOFT dont la date d'expiration est antérieure à l'heure de la base de données sont identifiées.
- **FR-EXP-002** Une seule instance du planificateur exécute un lot d'expiration à la fois.
- **FR-EXP-003** Les lots sont bornés, à 500 lignes par défaut.
- **FR-EXP-004** L'expiration fait passer la ligne en EXPIRED, réduit le stock réservé et écrit `StockReleased`, dans une seule transaction.
- **FR-EXP-005** Retraiter une ligne expirée ne libère jamais le stock deux fois.
- **FR-EXP-006** Le planificateur s'exécute toutes les 30 secondes par défaut.
- **FR-EXP-007** L'expiration est sûre avec plusieurs instances de l'application.
- **FR-EXP-008** Un checkout en erreur ne bloque pas les autres du lot.

### 4.6 Manquant au picking et réaffectation

- **FR-SPK-001** Le système consomme les événements `ShortPickReported`.
- **FR-SPK-002** L'événement identifie la commande, le SKU, la quantité manquante, le centre en échec et l'identifiant de l'événement.
- **FR-SPK-003** Les événements de manquant en double ne provoquent jamais une seconde compensation ni une seconde réaffectation.
- **FR-SPK-004** La ligne en échec passe en CANCELLED_SHORT_PICK.
- **FR-SPK-005** *(revisé)* Le stock est mis en quarantaine selon la politique de quarantaine (section 6.1). Par défaut, seules les unités manquantes sortent de l'ATP, et tout le solde est bloqué lorsqu'il ne resterait que peu de stock.
- **FR-SPK-006** Pour chaque manquant, un inventaire tournant est demandé au centre (`CycleCountRequested`). *(nouveau)*
- **FR-SPK-007** Le système demande un centre alternatif qui exclut celui en échec.
- **FR-SPK-008** La nouvelle ligne HARD de remplacement est créée par une mise à jour atomique du stock.
- **FR-SPK-009** Une réaffectation réussie publie `OrderReassigned`.
- **FR-SPK-010** Le remplacement conserve le lien avec la commande d'origine et avec la ligne en échec.
- **FR-SPK-011** Si la réaffectation échoue, la commande est escaladée avec `FulfillmentException`. Auparavant, les pannes du sourcing sont réessayées jusqu'au nombre de tentatives configuré.
- **FR-SPK-012** La réaffectation n'est jamais notifiée avant que le remplacement soit commité.

### 4.7 Annulation

- **FR-CAN-001** Les systèmes autorisés peuvent annuler une réservation.
- **FR-CAN-002** Annuler une réservation active libère son stock exactement une fois.
- **FR-CAN-003** L'annulation et son événement `StockReleased` sont atomiques.
- **FR-CAN-004** Annuler une réservation terminale est idempotent.
- **FR-CAN-005** Annuler une réservation libérée ou expédiée ne modifie pas le stock.

### 4.8 Expédition et délai maximal d'allocation *(nouveau)*

- **FR-SHP-001** Le système consomme les événements `ShipmentConfirmed` du domaine d'exécution.
- **FR-SHP-002** Une expédition fait passer la ligne HARD correspondante en FULFILLED et retire ses unités du stock réservé et du stock physique en une seule instruction, de sorte que l'ATP ne change pas (BR-018).
- **FR-SHP-003** La quantité expédiée doit correspondre à la quantité réservée. Toute autre quantité est une erreur et part dans la file des messages en échec.
- **FR-SHP-004** Une expédition notifiée deux fois n'a pas d'effet supplémentaire.
- **FR-SHP-005** Une ligne HARD sans expédition au-delà du TTL d'allocation (14 jours par défaut) passe en ALLOCATION_TIMED_OUT, libère son stock et est escaladée avec le motif `ALLOCATION_TIMEOUT`.

### 4.9 Mises à jour d'inventaire

- **FR-INV-001** Le système consomme les événements de stock physique et d'ajustement provenant de sources de confiance.
- **FR-INV-002** Les mises à jour conservent les quantités réservées, sauf si une correction indique le contraire.
- **FR-INV-003** Chaque mise à jour recalcule l'ATP et publie `AtpChanged`.
- **FR-INV-004** Les événements désordonnés sont détectés grâce à la version source (`sourceVersion`). Une version plus ancienne est ignorée.
- **FR-INV-005** Le stock en quarantaine reste non vendable jusqu'à ce qu'un ajustement autorisé le libère.
- **FR-INV-006** Un stock physique négatif peut être enregistré pour réconciliation ; l'ATP vendable n'est jamais négatif.

### 4.10 Traitement des événements

- **FR-EVT-001** Chaque événement consommé porte un `eventId` unique au niveau global.
- **FR-EVT-002** Les identifiants d'événements traités sont stockés avec une contrainte d'unicité.
- **FR-EVT-003** Un événement et ses changements métier sont traités dans une même transaction locale.
- **FR-EVT-004** Les échecs réessayables utilisent des topics de nouvelle tentative non bloquants, avec backoff exponentiel et gigue.
- **FR-EVT-005** Les événements épuisés ou invalides vont vers un topic de messages en échec.
- **FR-EVT-006** Les opérateurs peuvent inspecter et rejouer les messages en échec.
- **FR-EVT-007** Les événements d'un même agrégat utilisent une clé de partition stable.
- **FR-EVT-008** Les consommateurs tolèrent la livraison en double.
- **FR-EVT-009** Les schémas d'événements sont versionnés et compatibles ascendant (voir la section 8.4 de la spécification technique).

## 5. Cas d'utilisation

**UC-01 Consulter la disponibilité.** Préconditions : SKU et destination valides. Scénario principal : l'API valide la demande,
le système lit la projection d'ATP, applique l'éligibilité des centres et d'exécution, et renvoie la quantité disponible et
les options. Alternatives : SKU inconnu → non trouvé ; projection indisponible → 503 contrôlé, jamais une disponibilité inventée.

**UC-02 Créer une réservation SOFT.** Scénario principal : le client lance le checkout ; l'orchestrateur demande au sourcing
le meilleur centre ; PostgreSQL incrémente conditionnellement le stock réservé de chaque ligne ; des lignes SOFT avec TTL sont
insérées avec leurs événements `StockReserved` et `AtpChanged` ; la transaction est commitée ; l'API répond ; CDC publie les
événements et la projection d'ATP est mise à jour. Échecs : une mise à jour conditionnelle sans ligne → 409 et rien ne reste ;
une transaction annulée ne laisse ni réservation ni événement ; une publication retardée n'affecte jamais la base faisant autorité.

**UC-03 Confirmer le paiement.** Le consommateur enregistre l'identifiant de l'événement, les lignes SOFT passent en HARD, la
date d'expiration est supprimée, et `ReservationConfirmed` et `OrderReadyForPicking` sont écrits dans l'outbox dans la même
transaction. Si le checkout avait déjà expiré, UC-06 s'applique.

**UC-04 Expirer un checkout abandonné.** Une instance du planificateur détient le verrou du cluster, sélectionne un lot borné
de lignes SOFT échues et libère chaque checkout dans sa propre transaction, après avoir revérifié son état.

**UC-05 Se rétablir d'un manquant.** Le WMS publie `ShortPickReported`. Le consommateur déduplique l'événement, annule la ligne
en échec, met le stock en quarantaine selon la politique, demande un inventaire tournant, demande au sourcing un autre centre
(en excluant tous les centres en échec), crée une nouvelle ligne HARD et publie `OrderReassigned`. S'il n'existe pas de
remplacement, une `FulfillmentException` est publiée pour annulation ou traitement manuel.

**UC-06 Récupérer un paiement tardif.** Un paiement arrive pour un checkout dont les lignes ont expiré. Le système tente de
réserver de nouveau les mêmes SKU dans le centre d'origine, puis dans d'autres centres proposés par le sourcing. Le résultat
est une ligne HARD et un `OrderReadyForPicking`, ou une escalade `LATE_PAYMENT_OOS` s'il ne reste pas de stock. Un checkout
annulé est escaladé, jamais réactivé (BR-017).

**UC-07 Expédier une commande.** Le système d'exécution notifie `ShipmentConfirmed`. La ligne HARD passe en FULFILLED et ses
unités sortent ensemble du stock réservé et du stock physique (FR-SHP-002).

**UC-08 Libérer une allocation sans expédition.** Un filet de sécurité planifié recherche les lignes HARD plus anciennes que le
délai d'allocation, les libère et publie `FulfillmentException` avec le motif `ALLOCATION_TIMEOUT` pour qu'une personne examine la commande.

## 6. Politiques

### 6.1 Quarantaine sur manquant

`oms.reservation.quarantine-policy` accepte trois valeurs :

| Politique | Comportement | Quand l'utiliser |
|---|---|---|
| `BLOCK_ALL` | Tout le solde SKU-centre n'est pas vendable tant qu'une correction ne le libère pas. | Stock peu fiable, par exemple un lot perdu. |
| `MISSING_UNITS` | Seules les unités manquantes sortent de l'ATP. | Périodes de forte demande, quand le stock disponible a de la valeur. |
| `BY_REMAINING_STOCK` *(par défaut)* | Seules les unités manquantes sortent de l'ATP, sauf s'il ne reste que `quarantine-threshold` (2) unités vendables au maximum ; dans ce cas, tout le solde est bloqué. | Soldes intermédiaires. |

Chaque manquant demande en plus un inventaire tournant, pour vérifier l'écart sur l'étagère.

### 6.2 Délai maximal d'allocation

Le TTL d'allocation (`oms.reservation.hard-allocation-ttl`, 14 jours par défaut) doit être supérieur au plus long délai de
livraison réel. Une valeur plus courte peut libérer du stock d'une commande encore en préparation.

## 7. Interfaces externes

### 7.1 API REST

Toutes les requêtes exigent un jeton porteur. Les écritures exigent les scopes `reservations:write` (création) ou
`reservations:cancel` (annulation). Les requêtes qui modifient le stock exigent l'en-tête `Idempotency-Key`. Chaque réponse
inclut `X-Correlation-Id`.

**Créer une réservation** — `POST /api/v1/reservations`

```json
{
  "cartId": "cart-123",
  "orderId": "order-456",
  "items": [{ "sku": "SKU-001", "quantity": 1 }],
  "destination": { "country": "ES", "postalCode": "28001" }
}
```

Réponse `201 Created` (ou `200 OK` pour une requête répétée avec la même clé et le même contenu) :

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

**Autres endpoints**

| Méthode et chemin | Rôle |
|---|---|
| `GET /api/v1/reservations/{reservationId}` | État, centre, lignes et dates. |
| `POST /api/v1/reservations/{reservationId}/cancel` | Annule les lignes actives. Idempotent. |
| `GET /api/v1/availability?sku=&quantity=&postalCode=` | ATP par centre, classé par proximité. Cohérence éventuelle. |
| `GET /actuator/health/readiness` | Disponibilité à recevoir du trafic. Sans jeton. |

**Réponse de disponibilité**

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

### 7.2 Codes de statut HTTP

| Situation | Statut |
|---|---|
| Réservation créée | 201 |
| Requête répétée avec la même clé et le même contenu | 200 |
| Requête invalide | 400 |
| Jeton absent ou invalide | 401 |
| Jeton sans le scope nécessaire | 403 |
| Réservation ou SKU inconnu | 404 |
| Stock insuffisant ou transition d'état non autorisée | 409 |
| Clé d'idempotence réutilisée avec un autre contenu | 422 |
| Une dépendance est indisponible | 503 |

### 7.3 Format d'erreur

Les erreurs suivent la RFC 9457. Chaque problème inclut un `code` stable, le `correlationId` et le chemin `instance`.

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

| Code | Statut | Signification |
|---|---|---|
| `OMS_REQ_001` | 400 | Requête invalide. |
| `OMS_REQ_002` | 422 | Clé d'idempotence réutilisée avec un autre contenu. |
| `OMS_SEC_001` | 401 | Authentification requise. |
| `OMS_SEC_002` | 403 | Opération non accordée par le jeton. |
| `OMS_STOCK_001` | 409 | Stock insuffisant. |
| `OMS_STOCK_002` | 404 | SKU inconnu. |
| `OMS_RSV_001` | 404 | Réservation introuvable. |
| `OMS_RSV_002` | 409 | Transition de réservation non autorisée. |
| `OMS_SYS_001` | 503 | Dépendance indisponible ; une nouvelle tentative est possible. |
| `OMS_SYS_002` | 500 | Erreur inattendue ; les détails sont journalisés, jamais renvoyés. |

Les erreurs métier se distinguent des erreurs transitoires d'infrastructure. Les détails internes et les données personnelles
ne sont jamais renvoyés.

### 7.4 Événements

#### Enveloppe

Tous les événements ont la même enveloppe. L'`eventId` est la clé de déduplication.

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

#### Événements publiés

| Événement | Topic | Déclencheur | Données principales |
|---|---|---|---|
| StockReserved | `oms.reservation.events` | Ligne SOFT créée | ligne, checkout, SKU, quantité, centre, expiration |
| ReservationConfirmed | `oms.reservation.events` | SOFT → HARD | ligne, commande, SKU, quantité, centre |
| ReservationFulfilled | `oms.reservation.events` | Expédition | ligne, SKU, quantité, centre |
| StockReleased | `oms.reservation.events` | Expiration, annulation, rejet de paiement, manquant ou délai d'allocation | ligne, quantité, centre, `reason` |
| OrderReadyForPicking | `oms.order.events` | Paiement confirmé | commande, checkout, centre, articles |
| OrderReassigned | `oms.order.events` | Réaffectation réussie | commande, centre d'origine, nouveau centre, identifiants de la ligne en échec et de la nouvelle |
| FulfillmentException | `oms.order.events` | Réaffectation échouée, paiement tardif, délai d'allocation | commande, SKU, quantité, centre en échec, `reason` |
| CycleCountRequested | `oms.stock.events` | Manquant au picking | SKU, centre, quantité manquante, si bloqué |
| AtpChanged | `oms.stock.events` | Tout changement de stock | SKU, centre, ATP, version, date de mise à jour |

Motifs de `FulfillmentException` : `NO_ALTERNATIVE_CENTER`, `SOURCING_UNAVAILABLE`, `LATE_PAYMENT`, `LATE_PAYMENT_OOS`,
`ALLOCATION_TIMEOUT`. Motifs de `StockReleased` : `EXPIRED`, `CANCELLED`, `PAYMENT_REJECTED`, `SHORT_PICK`,
`ALLOCATION_TIMEOUT`.

#### Événements consommés

| Événement | Topic | Comportement requis |
|---|---|---|
| PaymentConfirmed | `payments.events` | Confirmer le checkout de façon idempotente (FR-PAY). `reservationId` et `paymentId` optionnels. |
| PaymentRejected | `payments.events` | Libérer les lignes SOFT actives. |
| ShortPickReported | `fulfillment.events` | Mettre en quarantaine, compenser et réaffecter (FR-SPK). |
| ShipmentConfirmed | `fulfillment.events` | Exécuter et décompter une seule fois (FR-SHP). Requiert `sourceVersion`. |
| PhysicalStockUpdated | `inventory.source.events` | Fixer le stock physique et de sécurité si la version est plus récente. |
| InventoryAdjusted | `inventory.source.events` | Appliquer une variation, éventuellement en libérant la quarantaine, si la version est plus récente. |

Les schémas formels se trouvent dans [`contracts/events`](../../contracts/events) et [`contracts/asyncapi.yaml`](../../contracts/asyncapi.yaml).
Ce sont des propositions tant que les équipes responsables ne les ont pas confirmées.

## 8. Sécurité et audit

- Authentifier chaque requête externe avec des jetons porteurs OAuth 2.0 (JWT). Seul le profil `local` peut le désactiver, pour le développement uniquement.
- Autoriser l'annulation, la levée de quarantaine, le rejeu et les opérations d'administration avec des scopes distincts.
- Chiffrer le trafic en transit et stocker les identifiants dans un coffre de secrets approuvé.
- Enregistrer qui ou quoi a effectué chaque correction manuelle de stock.
- Inclure l'identifiant de corrélation dans les réponses, les journaux et les événements.
- Ne pas stocker de données de carte de paiement.
- Supprimer les données personnelles des journaux et de la télémétrie.
- Appliquer des politiques de conservation aux registres métier, d'audit, de déduplication et de messages en échec. Implémenté pour la déduplication ; les messages en échec suivent la rétention du topic fixée par la
  plateforme, et les registres métier et d'audit ne sont pas encore couverts.

## 9. Critères d'acceptation

| ID | Critère |
|---|---|
| AC-01 | Concurrence : avec une seule unité et de nombreuses requêtes simultanées, exactement une réussit et l'ATP n'est jamais négatif. |
| AC-02 | Idempotence : des commandes en double avec la même clé et le même contenu créent une seule réservation et une seule allocation. |
| AC-03 | Publication atomique : une réservation commitée a son événement d'outbox ; une réservation annulée n'en a aucun. |
| AC-04 | Expiration : une exécution fait passer une ligne SOFT expirée en EXPIRED, libère sa quantité une fois et publie `StockReleased`. |
| AC-05 | Paiement : des événements `PaymentConfirmed` en double produisent une réservation HARD et une seule instruction de picking. |
| AC-06 | Manquant : un centre alternatif valide annule la ligne en échec, exclut le centre en échec, crée une ligne HARD et publie la réaffectation. |
| AC-07 | Reprise de la projection : après la perte des données Redis, la projection d'ATP est reconstruite sans modifier les réservations. |
| AC-08 | Expédition : une expédition et sa mise à jour d'inventaire décomptent une seule fois, dans n'importe quel ordre d'arrivée. |
| AC-09 | Paiement tardif : un paiement postérieur à l'expiration réserve de nouveau si du stock existe, et est escaladé sinon. |

## 10. Décisions métier ouvertes

Décidées dans cette version : la politique multi-lignes (tout ou rien dans un centre), la récupération des paiements tardifs,
la politique de quarantaine sur manquant, la règle de stock après expédition et le délai maximal d'allocation.

Restent ouvertes :

- L'expédition fractionnée entre plusieurs centres est-elle autorisée ?
- L'allocation partielle sur les checkouts multi-lignes.
- Qui informe le client des réaffectations ou des annulations ?
- Seuils d'approbation pour les corrections manuelles d'inventaire.
- Le TTL varie-t-il selon le canal ou le moyen de paiement ?
- Le nombre maximal de tentatives de réaffectation (10 par défaut, à confirmer).
- Rétention de l'outbox après publication.
- SLO chiffrés de latence, de retard de projection et de reprise (voir la spécification technique).
