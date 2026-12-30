[English](../en/technical-specification.md) · [Español](../es/especificacion-tecnica.md) · **Français**

# Spécification technique — Orchestrateur de stock et de réservations OMS

| | |
|---|---|
| Version | 1.1 (alignée sur l'implémentation) |
| Plateforme cible | Java 25, Spring Boot 4.2, PostgreSQL, Kafka, Redis, Kubernetes |
| Documents liés | [Spécification fonctionnelle](specification-fonctionnelle.md) · [Architecture](architecture.md) · [Guide d'implémentation](guide-implementation.md) |

## 1. Vue d'ensemble de l'architecture

Le système est une application hexagonale (ports et adaptateurs) répartie en quatre modules Maven. Les dépendances ne pointent
que vers l'intérieur :

```text
oms-domain  <-  oms-application  <-  oms-infrastructure  <-  oms-bootstrap
```

Le code du domaine et de l'application n'importe jamais de types Spring, JPA, Kafka, Redis ou HTTP. Ces frontières sont imposées
par des tests ArchUnit qui font échouer la compilation (section 17.2).

La conception combine :

- des transactions courtes et conditionnelles dans PostgreSQL comme seule autorité sur le stock ;
- un outbox transactionnel, publié par Debezium CDC ;
- Kafka avec des consommateurs idempotents, des topics de nouvelle tentative non bloquants et des topics de messages en échec ;
- une projection versionnée dans Redis pour les lectures ;
- des threads virtuels pour les E/S bloquantes, bornés par des pools et des timeouts.

## 2. Modules

### 2.1 oms-domain

Java 25 pur, avec les seules annotations JSpecify :

- `Reservation`, `ReservationGroup`, `ReservationStatus` (avec la table de transitions), `StockPosition` (règle de l'ATP).
- `Sku`, `CenterId`, `Quantity`, `Destination`, `FulfillmentCenter`, `ReservationId`, `ReservationGroupId`.
- `FulfillmentSaga` et `LatePaymentSaga` : machines à états des deux récupérations en plusieurs transactions.
- `QuarantinePolicy`, les événements de domaine (`DomainEvent`) et les exceptions de domaine.

### 2.2 oms-application

- **Ports d'entrée (cas d'utilisation) :** `CreateReservationUseCase`, `GetReservationUseCase`, `CancelReservationUseCase`,
  `ConfirmReservationUseCase`, `RejectPaymentUseCase`, `ExpireReservationsUseCase`, `ConfirmShipmentUseCase`,
  `HandleShortPickUseCase`, `RecoverLatePaymentsUseCase`, `UpdateInventoryUseCase`, `QueryAvailabilityUseCase`,
  `ProjectAvailabilityUseCase`.
- **Ports de sortie :** `TransactionPort`, `ClockPort` (heure de la base de données), `ReservationRepositoryPort`, `InventoryPort`,
  `OutboxPort`, `ProcessedEventPort`, `IdempotencyPort`, `SourcingPort`, `SagaRepositoryPort`,
  `LatePaymentSagaRepositoryPort`, `AvailabilityProjectionPort`, `CenterDirectoryPort`, `MetricsPort`.
- **Services** qui implémentent les cas d'utilisation. Ils ne contiennent aucun code de framework, si bien qu'ils s'exécutent dans
  des tests unitaires avec des adaptateurs en mémoire qui annulent les changements en cas d'échec.

### 2.3 oms-infrastructure

- `persistence` : dépôts JDBC et instructions conditionnelles du stock, écrivain d'outbox, tables de déduplication et de sagas.
  On utilise `JdbcClient` plutôt que JPA (ADR-6).
- `sourcing` : `LocalSourcingAdapter` (classe les centres depuis la base du OMS) et `HttpSourcingAdapter` (appelle le moteur
  de sourcing avec timeouts, bulkhead et circuit breaker).
- `redis` : la projection d'ATP.
- `web` : contrôleurs REST, problem details, configuration de sécurité et identifiants de corrélation.
- `messaging` : listeners Kafka, annotation de nouvelle tentative et de messages en échec, et analyse des événements.
- `scheduling` : tâches protégées par ShedLock.
- `observability` : métriques Micrometer.

### 2.4 oms-bootstrap

Point d'entrée Spring Boot, propriétés de configuration, câblage des cas d'utilisation, `application.yml` et migrations Flyway.
Il ne contient aucune règle métier.

## 3. Modèle de concurrence

### 3.1 Threads virtuels

Les threads virtuels sont activés (`spring.threads.virtual.enabled=true`). Ils n'ajoutent pas de capacité en aval : chaque
ressource a donc une limite explicite :

| Ressource | Limite |
|---|---|
| Pool JDBC | `DB_POOL_SIZE` (20 par défaut) |
| Instructions de base de données | timeout de requête de 5 s ; timeout de transaction de 10 s |
| HTTP de sourcing | timeout de connexion de 500 ms, de lecture de 2 s, 50 appels concurrents |
| Redis | timeout de 250 ms |
| Consommateurs Kafka | `KAFKA_CONCURRENCY` (3 par défaut) |

Aucun état local au thread ne porte de données métier. L'identifiant de corrélation voyage dans le MDC pour les journaux et dans
des paramètres explicites pour les événements.

### 3.2 Allocation atomique du stock

Les verrous distribués ne protègent jamais l'allocation normale. Les changements de stock sont des instructions conditionnelles
uniques :

```sql
-- réserver
UPDATE inventory_stock
SET reserved_qty = reserved_qty + :quantity, version = version + 1, updated_at = CURRENT_TIMESTAMP
WHERE sku = :sku AND center_id = :centerId
  AND quarantine = FALSE
  AND physical_qty - reserved_qty - quarantined_qty - safety_stock >= :quantity
RETURNING *;
```

Zéro ligne modifiée signifie stock insuffisant ou non éligible. La libération, l'expédition et la mise en quarantaine suivent le
même schéma (`reserved_qty >= :quantity`). La transition d'état de la réservation est vérifiée dans le domaine et persistée avec
une condition de version, de sorte qu'une ligne n'est libérée que depuis un état actif.

### 3.3 Frontières des transactions

Chaque cas d'utilisation s'exécute dans de courtes transactions locales. Les appels distants ne sont jamais exécutés dans une transaction.

| Opération | Contenu de la transaction |
|---|---|
| Créer une réservation | Vérifier la clé d'idempotence → allocation conditionnelle par ligne → insérer les lignes → événements d'outbox → enregistrer le résultat. Le sourcing est appelé avant, hors transaction. Un conflit sur un centre annule ce centre et essaie le suivant. |
| Confirmer le paiement | Enregistrer l'identifiant de l'événement → verrouiller les lignes du checkout → SOFT → HARD → outbox. Un identifiant en double met fin au traitement. |
| Expirer | Une transaction par checkout : verrouiller → revérifier l'état et l'échéance → libérer → outbox. |
| Manquant au picking | Transaction A : enregistrer l'événement, marquer la ligne en échec, mettre en quarantaine, créer la ligne de saga, outbox. Sourcing (hors transaction). Transaction B : verrouiller la saga, réserver dans le premier centre disposant de stock, créer le remplacement, outbox. |
| Paiement tardif | Démarrer la récupération (ligne de saga) dans la transaction du paiement. Chaque tentative : sourcing (hors transaction) → réserver et écrire les nouvelles lignes dans une transaction. |
| Expédition | Enregistrer l'événement → verrouiller les lignes → FULFILLED → décompter le stock → outbox. |

### 3.4 Verrous et isolation

- On utilise READ COMMITTED. Tous les invariants de stock sont appliqués par des écritures conditionnelles et des contraintes CHECK.
- Les lignes d'un checkout sont verrouillées par `SELECT ... FOR UPDATE`, toujours dans le même ordre de SKU, ce qui évite les
  interblocages entre checkouts multi-lignes (testé dans `ConcurrencyIT`).
- Changer le niveau d'isolation exige d'abord des tests de charge et d'interblocage.

## 4. Persistance

Le schéma est défini par les migrations Flyway de `oms-bootstrap/src/main/resources/db/migration`.

| Table | Rôle | Contraintes clés |
|---|---|---|
| `fulfillment_centers` | Centres, type, pays, code postal, indicateur d'activité. | Contrôle du type d'exécution. |
| `inventory_stock` | Quantités physique, réservée, en quarantaine et de sécurité ; indicateur de quarantaine ; version source. | PK (`sku`, `center_id`) ; CHECK de non-négativité. |
| `stock_reservations` | Une ligne par ligne de SKU : groupe de checkout, commande ou panier, centre, quantité, destination, état, expiration, ligne d'origine. | Contrôle des états ; SOFT exige une expiration ; HARD l'interdit ; quantité > 0 ; au plus un remplacement par ligne. |
| `outbox_events` | Enveloppes complètes des événements (JSONB). | PK `event_id`. |
| `processed_events` | Identifiants des événements consommés. | PK `event_id`. |
| `idempotency_keys` | Clés d'idempotence avec le hachage de la requête et la ressource résultante. | PK de la clé. |
| `fulfillment_sagas` | Récupérations sur manquant. | PK = identifiant de l'événement qui la démarre. |
| `late_payment_sagas` | Récupérations de paiements tardifs. | PK = identifiant de l'événement de paiement ; une par checkout (groupe unique). |
| `shedlock` | Verrous de cluster pour les tâches planifiées. | PK nom. |

Les index soutiennent la requête d'expiration (index partiel sur les lignes SOFT), la requête d'expédition et de délai maximal
(index partiel sur les lignes HARD), les requêtes de sagas en attente, et les recherches par commande, groupe et SKU-centre.

**Nommage.** Tables et colonnes sont en `snake_case`. La spécification d'origine utilisait des noms sans séparateur ; ils ont été
remplacés pendant l'implémentation.

## 5. Règles d'états des réservations

```text
SOFT  -> HARD, EXPIRED, CANCELLED
HARD  -> FULFILLED, CANCELLED, CANCELLED_SHORT_PICK, ALLOCATION_TIMED_OUT
EXPIRED, CANCELLED, CANCELLED_SHORT_PICK, FULFILLED, ALLOCATION_TIMED_OUT -> (aucun)
```

La table de transitions est un `switch` dans `ReservationStatus`. Un remplacement est toujours une nouvelle ligne
(`replacementAt`, `reservedAgainAt`) ; la ligne en échec n'est jamais réutilisée.

## 6. Planificateur d'expiration

| Paramètre | Par défaut |
|---|---|
| Intervalle | 30 s (`oms.scheduling.expiry-interval`) |
| Taille de lot | 500 lignes (`oms.reservation.expiry-batch-size`) |
| Verrou | ShedLock, nom `releaseExpiredSoftReservations`, verrou d'au plus 5 minutes, horloge de la base de données |
| Horloge | `CURRENT_TIMESTAMP` de PostgreSQL (BR-012) |

La sélection utilise l'index :

```sql
SELECT reservation_id, group_id FROM stock_reservations
WHERE status = 'SOFT' AND expires_at < CURRENT_TIMESTAMP
ORDER BY expires_at, reservation_id
LIMIT 500;
```

L'état et l'échéance sont revérifiés sous verrou de ligne, car un paiement peut entrer en concurrence avec l'expiration. Une
exécution traite jusqu'à 20 lots complets consécutifs.

Autres tâches planifiées :

| Tâche | Intervalle par défaut | Verrou |
|---|---|---|
| Libérer les lignes SOFT expirées | 30 s | `releaseExpiredSoftReservations` |
| Marquer comme dépassées les lignes HARD sans expédition | 1 h | `timeOutStaleAllocations` |
| Reprendre les sagas en attente de manquant et de paiement tardif | 1 min | `resumePendingSagas` |
| Reconstruire la projection d'ATP à partir du stock | 15 min | `rebuildAtpProjection` (verrou de 30 min) |

## 7. Manquants et sagas

### 7.1 Manquant au picking

1. La transaction A enregistre l'événement, marque la ligne HARD comme CANCELLED_SHORT_PICK, libère ses unités réservées, met en
   quarantaine les unités manquantes selon la politique (section 6.1 de la spécification fonctionnelle), insère une ligne
   `fulfillment_sagas` à l'état RESOURCING, et écrit `StockReleased`, `AtpChanged` et `CycleCountRequested`.
2. Le sourcing est interrogé pour des candidats, en excluant tous les centres déjà en échec pour ce SKU. Le résultat est
   filtré à nouveau dans l'application, afin qu'une exclusion ne puisse pas être contournée (BR-009).
3. La transaction B verrouille la saga, réserve dans le premier candidat qui a encore du stock, insère la ligne de remplacement,
   passe la saga à REASSIGNED et écrit `OrderReassigned`. Si aucun candidat ne convient, la saga passe à FAILED et une
   `FulfillmentException` est écrite.
4. Une panne du sourcing incrémente le compteur de tentatives de la saga. L'événement redélivré, ou la tâche `resumePendingSagas`,
   la reprend. Après `oms.reservation.max-resourcing-attempts` tentatives, la saga échoue et est escaladée.

L'identifiant de la saga est celui de l'événement qui la démarre ; ainsi, une redélivrance retrouve sa propre saga au lieu d'en créer une autre.

### 7.2 Paiement tardif

1. Un `PaymentConfirmed` pour un checkout dont toutes les lignes sont EXPIRED crée une ligne `late_payment_sagas` en RESERVING.
2. Chaque tentative réserve de nouveau toutes les lignes : d'abord dans le centre d'origine, puis dans les centres proposés par le
   sourcing. La réservation est une nouvelle ligne HARD liée à la ligne expirée, et `OrderReadyForPicking` est écrit.
3. Si aucun centre n'a de stock, la saga passe à FAILED et chaque ligne produit `FulfillmentException(LATE_PAYMENT_OOS)`.
4. Un checkout annulé n'est jamais réactivé ; le paiement produit `FulfillmentException(LATE_PAYMENT)` (BR-017).

### 7.3 Expédition

`ShipmentConfirmed` porte `sourceVersion`, la version du registre de sortie de marchandise dans la même séquence que les
événements d'inventaire de ce SKU et de ce centre. L'instruction d'inventaire :

- réduit toujours le stock réservé de la quantité expédiée ;
- réduit le stock physique uniquement si le `source_version` de la ligne est antérieur à la version de l'expédition, afin qu'un
  instantané d'inventaire qui reflète déjà la sortie de marchandise ne décompte pas une seconde fois ;
- fait avancer `source_version` jusqu'à la plus grande des deux valeurs.

Si l'instantané physique arrive après l'expédition avec une version qui inclut déjà la sortie, il est appliqué sans décompte
supplémentaire. Un instantané obsolète qui arrive plus tard est ignoré (FR-INV-004).

## 8. Conception Kafka

### 8.1 Topics

| Topic | Sens | Clé de partition |
|---|---|---|
| `oms.reservation.events` | publié | identifiant de ligne |
| `oms.order.events` | publié | identifiant de commande |
| `oms.stock.events` | publié | `sku:centerId` |
| `payments.events` | consommé | identifiant de commande |
| `fulfillment.events` | consommé | identifiant de commande |
| `inventory.source.events` | consommé | `sku:centerId` |

Les noms sont configurables (`oms.kafka.topics.*`). Les noms de production suivent la convention de l'organisation et doivent être
confirmés par les équipes responsables.

### 8.2 Sémantique de livraison

Le transport est au moins une fois. Les effets sont exactement une fois au sens métier grâce à :

- des transactions atomiques de base de données ;
- des identifiants d'événements uniques dans `processed_events` ;
- des transitions d'état idempotentes ;
- des clés de partition déterministes ;
- l'outbox transactionnel.

Le système ne revendique pas une livraison exactement une fois de bout en bout.

### 8.3 Nouvelles tentatives et messages en échec

`@NonBlockingRetry` entoure chaque listener :

- jusqu'à 7 tentatives (`oms.kafka.retry.attempts`), avec backoff exponentiel de 1 s à 30 s et gigue, environ une minute au total ;
- chaque topic d'origine a donc besoin des topics de nouvelle tentative `-retry-0` à `-retry-5` et `-dlt` ;
- les topics de nouvelle tentative utilisent des suffixes indexés (`payments.events-retry-0`, …), de sorte que les noms ne changent pas entre les redémarrages ;
- `DomainException` et `InvalidEventException` sont exclues des nouvelles tentatives et vont directement au topic de messages en échec
  (`payments.events-dlt`) ;
- un `@DltHandler` enregistre le message en échec comme métrique et entrée de journal, et l'enregistrement est conservé dans le topic pour inspection.

Les échecs sont classés ainsi :

- **Réessayables :** timeouts, erreurs de connexion, erreurs transitoires de base de données, dépendances indisponibles.
- **Non réessayables :** JSON mal formé, champs obligatoires absents, `eventVersion` non prise en charge, états impossibles.

Le rejeu des messages en échec est une opération manuelle et autorisée. `{topic}` est le topic d'origine, par exemple `payments.events` :

```text
GET  /actuator/deadletters                      # messages conservés par topic d'origine (oms:operate)
GET  /actuator/deadletters/{topic}?limit=20     # enregistrements, causes et contenu ; accepte ?fromOffset= (oms:operate)
POST /actuator/deadletters/{topic}              # rejouer, 100 enregistrements au plus (oms:replay)
     {"partition": 0, "offset": 12, "count": 1}
```

- Le rejeu exécute le listener du topic d'origine à l'intérieur du service. Rien n'est publié dans Kafka : les autres
  consommateurs d'un topic partagé ne reçoivent donc pas l'événement une seconde fois.
- Un lot est rejoué dans l'ordre des offsets et s'arrête au premier échec. L'enregistrement reste dans le dead-letter topic.
- `PROCESSED` signifie que le listener n'a levé aucune erreur, pas que l'état a changé : les doublons et les versions de
  stock périmées sont ignorés comme lors d'une redistribution. Un `InventoryAdjusted` antérieur à la version actuelle de
  la source est donc sans effet.
- Avant de rejouer un ancien événement, vérifiez qu'il s'applique encore : un `PaymentRejected` sans `reservationId`
  agit sur la dernière réservation SOFT de la commande.
- Chaque rejeu est journalisé avec le sujet du jeton et compté dans `oms.events.dead_letter_replays`.
- Un message en échec plus ancien que `oms.retention.processed-events` est refusé, car un rejeu antérieur peut ne plus
  être mémorisé.

### 8.4 Enveloppe et versions des événements

Les champs de l'enveloppe et les données de chaque événement sont définis dans la spécification fonctionnelle (section 7.4) et dans
`contracts/events`. `eventVersion` vaut 1. Au sein d'une version, les changements sont compatibles ascendants : on peut ajouter
des champs, mais jamais en supprimer ni en changer le type.

## 9. Outbox et CDC

Chaque changement métier écrit ses événements dans `outbox_events` dans la même transaction. L'implémentation de `OutboxPort` est
annotée `Propagation.MANDATORY`, si bien qu'écrire un événement hors transaction échoue.

Le connecteur Debezium PostgreSQL (`deploy/debezium/outbox-connector.json`) lit les insertions commitées avec le plugin
`pgoutput` et les route avec le routeur d'événements outbox :

- la route est la colonne `aggregate_type` (`reservation`, `order`, `stock`), donnant `oms.<agrégat>.events` ;
- la clé de partition est `aggregate_id` ;
- la valeur est l'enveloppe stockée ; les mises à jour et suppressions sont ignorées.

Exigences CDC de la spécification d'origine et leur état :

| Exigence | État |
|---|---|
| Capturer uniquement les insertions commitées | Fait (réplication logique). |
| Conserver les identifiants d'événements | Fait. |
| Router par type d'événement | Fait (par type d'agrégat). |
| Préserver l'ordre des agrégats | Fait (clé de partition). |
| Surveiller le retard du connecteur | Les métriques du connecteur doivent être branchées sur la plateforme. |
| Redémarrer sans perte | Fait (offsets du slot de réplication). |
| Nettoyer les lignes publiées | Non fait ; voir les décisions ouvertes. |

Les consommateurs restent idempotents, car CDC et Kafka peuvent redélivrer.

## 10. Projection d'ATP (Redis)

### 10.1 Conception des clés

Un hash par SKU : `oms:atp:{sku}`, avec un champ par centre. Chaque valeur est `version|atp|updatedAt`.

```text
HGET oms:atp:SKU-001 MADRID-01  ->  "12|4|2026-12-23T12:00:00Z"
```

Un seul `HGETALL` répond à une consultation de disponibilité.

### 10.2 Règles de la projection

- Un script Lua n'écrit une valeur que si sa version est supérieure ou égale à celle stockée. Les mises à jour anciennes sont écartées (BR-015).
- La projection est écrite à partir des événements `AtpChanged`, qui portent l'ATP faisant autorité et la version de la ligne.
- La tâche de reconstruction recalcule chaque position à partir de `inventory_stock` par pages de 1000. Elle ne modifie jamais les réservations.
- Les entrées n'expirent pas. La tâche de reconstruction et les règles de version rendent l'expiration inutile.
- Redis n'est jamais une entrée pour une réservation (FR-AVL-005).

### 10.3 Cohérence et dégradation

L'API de disponibilité est à cohérence éventuelle. Une réponse positive périmée peut donner lieu à un 409 contrôlé au moment de
réserver, jamais à une vente au-delà du stock.

- Redis indisponible : la disponibilité répond 503 ; les réservations continuent via PostgreSQL (testé dans `AvailabilityIT`).
- SKU connu dans PostgreSQL mais absent de Redis : 503 avec le message « temporairement indisponible », pas « inconnu » (FR-AVL-007).

## 11. Intégration avec le sourcing

`SourcingPort` reçoit les lignes (SKU et quantité), la destination, les centres exclus, l'identifiant de commande et l'identifiant
de corrélation, et renvoie les centres candidats classés.

**Adaptateur local (par défaut).** Classe les centres actifs du pays de destination par proximité du code postal, puis par plus
petit stock restant pour les lignes demandées.

**Adaptateur HTTP.** Appelle `POST /api/v1/sourcing/candidates` avec un corps JSON contenant `items`, `country`,
`postalCode`, `excludedCenterIds`, `orderId`, et un en-tête `X-Correlation-Id`. La réponse est
`{"candidates": [{"centerId": "..."}]}`.

Exigences techniques appliquées par l'adaptateur HTTP :

- timeouts de connexion et de lecture ;
- un bulkhead (n'attend pas de place libre) ;
- un circuit breaker (s'ouvre à 50 % d'échecs sur 20 appels et reste ouvert 10 s) ;
- métriques par résultat (`oms.sourcing.calls`) ;
- pas de nouvelles tentatives : ce sont les appelants qui décident, car l'opération n'est pas toujours sûre à répéter.

Le contrat est vérifié par un test Pact (`contracts/pacts`). C'est une proposition tant que l'équipe du moteur de sourcing ne l'a pas vérifiée.

## 12. Adaptateur REST

- Spring Web MVC sur threads virtuels.
- Validation Bean Validation à la frontière, traduite en `OMS_REQ_001`.
- Problem details RFC 9457 avec `code` et `correlationId` (section 7.3 de la spécification fonctionnelle).
- `Idempotency-Key` obligatoire à la création et à l'annulation de réservations.
- `X-Correlation-Id` est accepté de l'appelant s'il respecte `[A-Za-z0-9._-]{1,100}` ; sinon, il est généré.
- Les contrôleurs n'appellent que les ports d'entrée (vérifié par ArchUnit).
- La taille des requêtes et les limites de débit sont appliquées par la passerelle API, pas par le service.
- La documentation OpenAPI n'est pas encore publiée.

## 13. Sécurité

- Serveur de ressources OAuth 2.0 avec validation des JWT (`spring.security.oauth2.resourceserver`).
- Scopes : `reservations:write` (création), `reservations:cancel` (annulation), `oms:operate` (endpoints d'actuator), `oms:replay` (rejeu des messages en échec).
- Le profil `local` désactive l'authentification. Il ne doit jamais être exécuté en dehors du poste d'un développeur.
- Les ACL Kafka par producteur et consommateur, l'authentification Redis et les utilisateurs de base de données à privilèges minimaux
  sont des exigences de la plateforme, non configurées dans cette application.
- Les secrets arrivent par des variables d'environnement que la plateforme injecte depuis son coffre de secrets.

## 14. Observabilité

### 14.1 Métriques

| Métrique | Type | Étiquettes |
|---|---|---|
| `oms.reservations.attempts` | compteur | `outcome` (created, replayed, out_of_stock, sourcing_unavailable) |
| `oms.allocation.conflicts` | compteur | |
| `oms.reservations.expired` | compteur | |
| `oms.reservations.expiry.backlog` | jauge | lignes SOFT échues pas encore libérées |
| `oms.reservations.expiry.oldest.seconds` | jauge | âge de la plus ancienne ligne SOFT échue |
| `oms.reservations.allocation.timeouts` | compteur | alerter sur toute hausse |
| `oms.payments.late` | compteur | `outcome` (recovered, out_of_stock, unavailable, escalated) |
| `oms.resourcing` | compteur | `outcome` (reassigned, no_alternative, unavailable) |
| `oms.sagas.pending` | jauge | sagas en attente de manquant et de paiement tardif |
| `oms.sourcing.calls` | minuteur | `outcome` |
| `oms.events.dead_letters` | compteur | `topic` |

La spécification d'origine demande en plus le retard des consommateurs Kafka, le retard de l'outbox vers Kafka, le retard de la
projection Redis et l'utilisation du pool de base de données. Ces métriques viennent de Kafka, Debezium et Hikari de la plateforme
et doivent figurer dans les tableaux de bord.

### 14.2 Traces et journaux

OpenTelemetry (`spring-boot-starter-opentelemetry`) instrumente HTTP, JDBC, Kafka et Redis. Les journaux sont structurés et portent
l'identifiant de corrélation dans le MDC. Aucune donnée personnelle ni donnée de paiement n'est journalisée.

### 14.3 Alertes

Alerter sur : retard soutenu de l'outbox ou de CDC ; retard des consommateurs au-delà du seuil ; croissance du backlog d'expiration ;
tout message en échec ; hausse des délais maximaux d'allocation ; croissance des sagas en attente ; échecs du sourcing ; épuisement
du pool de base de données ; retard de la projection Redis.

## 15. Résilience

| Panne | Comportement |
|---|---|
| Redis indisponible | Les réservations continuent ; la disponibilité répond 503. |
| Kafka indisponible | Les transactions métier sont commitées dans l'outbox ; la publication reprend après la reprise. |
| CDC indisponible | L'outbox s'accumule ; les alertes se déclenchent avant les limites de rétention. |
| Sourcing indisponible | Les nouvelles réservations échouent vite avec 503. Les manquants et paiements tardifs conservent leur saga et réessaient. |
| PostgreSQL indisponible | Les opérations qui modifient le stock échouent. Aucune réservation n'est jamais acceptée de façon optimiste. |
| Paiement ou événement WMS en double | Non-op idempotent. |
| Pod arrêté au milieu d'un événement | La transaction est annulée ; l'événement est redélivré et reprend sa saga. |
| Un pod tombe | Les autres pods continuent ; ShedLock et le rééquilibrage Kafka préservent le traitement. |

## 16. Performance et capacité

Objectifs à valider par des tests de charge (premières mesures, sur une seule machine de développement, dans `load/README.md`) :

| Objectif | Valeur initiale |
|---|---|
| Latence de lecture de disponibilité | p95 inférieur à 30 ms avec Redis sain |
| Latence de réservation | à fixer après les tests de base de données et de sourcing ; suivre p50, p95 et p99 séparément |
| Vente au-delà du stock | aucune, à la concurrence maximale modélisée |
| Retard de projection | p95 et maximum à définir |
| Réservations expirées | traitées dans l'intervalle du planificateur plus le temps de backlog |
| Point de reprise | aucune réservation confirmée perdue |

Les modèles de capacité doivent inclure la concurrence du Black Friday, le biais vers les SKU très demandés, les limites de
connexions, le nombre de partitions, le débit de Redis, la croissance de l'outbox pendant les pannes et la rétention des messages en échec.

## 17. Stratégie de tests

### 17.1 Tests unitaires et de contrat

| Zone | Tests |
|---|---|
| Domaine | Table de transitions ; invariants de quantité ; règle de l'ATP ; transitions de sagas ; construction des remplacements et des paiements tardifs. |
| Application | Tous les cas d'utilisation avec des adaptateurs en mémoire : création, bascule de centre, répétitions, paiements tardifs, manquants, expéditions, délais maximaux, seuils de quarantaine. |
| Infrastructure | Analyse des événements ; client de sourcing contre un serveur HTTP local (timeouts, circuit breaker, en-têtes) ; conformité des schémas d'événements publiés et consommés ; test Pact du moteur de sourcing. |

### 17.2 Tests d'architecture

`HexagonalArchitectureTest` (ArchUnit, 23 règles) vérifie :

- que les couches ne dépendent que vers l'intérieur, et qu'aucune couche n'est accédée depuis l'extérieur de celles qui sont autorisées ;
- que le code du domaine est du Java pur avec JSpecify ;
- que le code d'application ne dépend que du domaine et de l'application ;
- que les ports sont des interfaces ; les services implémentent les ports d'entrée ; les adaptateurs implémentent les ports de sortie ;
- que les contrôleurs n'appellent que les ports d'entrée et que les listeners Kafka n'appellent que les cas d'utilisation ;
- que rien n'envoie directement vers Kafka (les événements passent par l'outbox) ;
- qu'il n'existe aucun cycle entre paquets ni dépendance entre adaptateurs d'infrastructure ;
- que le code central ne lit jamais l'horloge système ; l'heure de la réservation est celle de la base de données ;
- que les dépendances sont injectées par le constructeur ;
- que tous les listeners ont des nouvelles tentatives configurées, et que les exceptions du cœur sont classées.

Une vérification préalable s'assure que chaque couche est réellement importée. Sans elle, un lecteur de bytecode qui échouerait
silencieusement ferait réussir les règles à vide.

### 17.3 Nullabilité

Les paquets sont `@NullMarked`. NullAway s'exécute pendant la compilation du code de production (profil `nullness`, actif par
défaut dans Maven). Le code de test est exclu.

### 17.4 Tests d'intégration

Ils s'exécutent contre PostgreSQL 17, Kafka 4.1 et Redis 7 réels, avec Testcontainers (`mvn verify`) :

| Classe | Couvre |
|---|---|
| `ReservationApiIT` | Contrat REST, codes de statut, format des problèmes, répétitions, scopes, validation. |
| `ConcurrencyIT` | Une unité face à 100 acheteurs ; un SKU très demandé entre centres ; requêtes identiques simultanées ; checkouts multi-lignes dans l'ordre inverse ; paiement face à l'expiration ; annulation face au paiement ; plusieurs workers d'expiration ; manquants en double ; corrections de stock en concurrence avec les réservations. |
| `EventFlowIT` | Paiements redélivrés ; rejets ; manquants avec topics de nouvelle tentative ; une saga terminée par la tâche de reprise ; ordre de l'inventaire ; messages en échec ; enveloppes d'outbox ; expédition dans n'importe quel ordre. |
| `KafkaOutageIT` | Réservations et readiness pendant que le broker est figé ; les consommateurs reprennent. |
| `DatabaseOutageIT` | Une base muette donne 503 en un temps borné ; une connexion coupée en pleine transaction prend effet une seule fois. |
| `CdcOutageIT` | Les événements écrits puis purgés pendant la pause de Debezium sont tout de même publiés. |
| `QuarantineIT` | Chaque politique et seuil de quarantaine, contre le SQL. |
| `AvailabilityIT` | Reconstruction et classement de la projection ; projection alimentée par Kafka ; ordre des versions ; panne de Redis. |
| `MaintenanceJobsIT` | Comportement du verrou de cluster des tâches d'expiration et de délai maximal. |

Chaque test d'intégration vérifie en fin d'exécution l'invariant selon lequel le stock réservé égale la somme des réservations actives.

### 17.5 Injection de pannes

Implémenté : Redis en pause (`AvailabilityIT`), sourcing qui échoue sur demande (`FaultySourcing`) et événements redélivrés.
Pas encore implémenté : panne de Kafka, pause de CDC, bascule de base de données et arrêt de pods pendant le traitement.

## 18. Déploiement

- L'image de conteneur et les manifestes Kubernetes ne sont pas encore dans le dépôt.
- La disponibilité ne dépend que de PostgreSQL : une panne de Redis ou de Kafka dégrade le service sans le redémarrer.
- La vitalité ne dépend pas des systèmes en aval.
- Arrêt maîtrisé : `server.shutdown=graceful`, 30 s par phase d'arrêt.
- Le budget d'interruption des pods, les demandes de ressources et la mise à l'échelle horizontale seront définis par des tests de charge.
- Les threads virtuels ne justifient pas une concurrence illimitée : les tailles de pool et les limites de débit restent explicites.

## 19. Évolution du schéma

- Les changements de schéma sont compatibles ascendants pendant les déploiements progressifs.
- Les changements additifs sont publiés avant le code qui les utilise ; les changements destructifs attendent que les anciennes versions aient disparu.
- Les migrations sont des scripts Flyway. V1 à V4 sont incluses. V4 renforce le contrôle des états et ajoute la table des paiements tardifs.
- Les migrations sur de grandes tables évitent les verrous exclusifs longs ; les index sont créés en tenant compte du volume de production.
- Les schémas d'événements suivent la politique de compatibilité de la section 8.4.

## 20. Portes de qualité CI/CD

Le pipeline exécute, dans l'ordre : compilation avec Java 25 ; NullAway ; tests unitaires ; tests d'architecture ; tests d'intégration ;
tests de contrat ; analyse statique ; analyse des vulnérabilités des dépendances et des images ; validation des migrations ;
contrôle de régression de performance sur les chemins d'allocation ; validation des manifestes de déploiement.
Dans ce dépôt, seules les six premières sont configurées, dans
`.github/workflows/ci.yml` ; les tests de contrat couvrent les schémas d'événements et le côté consommateur du Pact.

### Conservation

Un job horaire supprime les enregistrements techniques par lots, chacun validé séparément :

| Table | Supprimé quand | Propriété |
|---|---|---|
| `outbox_events` | Âgé de 7 jours. Debezium lit le write-ahead log et ignore les suppressions. Sans archivage. | `oms.retention.outbox` |
| `processed_events` | Âgé de 30 jours. Doit dépasser la rétention des topics consommés. | `oms.retention.processed-events` |
| `idempotency_keys` | `expires_at` est dépassé. | `oms.reservation.idempotency-retention` |

## 21. Exploitation

Des runbooks sont nécessaires pour :

1. Rejouer un événement de la file des messages en échec.
2. Reconstruire la projection d'ATP de Redis (`ProjectAvailabilityUseCase.rebuild`).
3. Récupérer un connecteur CDC arrêté.
4. Enquêter sur le retard de l'outbox.
5. Libérer la quarantaine après une vérification de stock (`InventoryAdjusted` avec `releaseQuarantine`).
6. Traiter un paiement tardif ou une escalade `LATE_PAYMENT_OOS`.
7. Réconcilier inventaire et réservations.
8. Traiter une saga bloquée.
9. Enquêter sur un `ALLOCATION_TIMEOUT`.
10. Mettre à l'échelle les consommateurs sans casser l'ordre des partitions.
11. Nettoyer en toute sécurité les registres de déduplication et d'idempotence.

## 22. Décisions et questions ouvertes

| Sujet | État |
|---|---|
| Java 25 et Spring Boot 4.2 comme cible | Adopté. |
| Disponibilité dans la même application Web MVC (pas WebFlux) | Adopté ; un service de lecture séparé reste une option pour des volumes de lecture très élevés. |
| Archivage de l'outbox avant suppression | Ouvert. Les lignes sont supprimées à 7 jours sans archivage. |
| Technologie des schémas d'événements | JSON Schema, compatibilité BACKWARD ; le registre sera choisi avec l'équipe plateforme. |
| Quarantaine sur manquant | Décidé : `BY_REMAINING_STOCK` avec seuil 2. |
| Récupération des paiements tardifs | Décidé : réserver de nouveau et, sans stock, escalader avec `LATE_PAYMENT_OOS`. |
| Sémantique des transactions multi-articles | Décidé : tout ou rien dans un centre. |
| ShedLock avec un leader ou plusieurs workers | Décidé : ShedLock ; la requête d'expiration et les verrous de ligne rendent déjà sûrs plusieurs workers. |
| SLO chiffrés | Ouvert ; à fixer avec les tests de charge. |
