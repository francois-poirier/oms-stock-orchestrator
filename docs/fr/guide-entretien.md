[English](../en/interview-guide.md) · [Español](../es/guia-entrevista.md) · **Français**

# Guide d'entretien technique — Tech Lead / Architecte (Orchestrateur de réservations et de stock)

Ce guide présente trois questions d'entretien pour un poste de Tech Lead / Architecte sur un système de gestion de commandes (OMS)
basé sur Java, Spring Boot et Apache Kafka. Chaque question comprend un scénario et une réponse modèle. Les réponses renvoient à la
conception décrite dans le document d'[architecture](architecture.md).

---

## Question 1 : forte concurrence, protection des systèmes legacy et zéro vente au-delà du stock

### Scénario proposé

> *« Il est 22 h le jeudi avant le Black Friday. Nous lançons une vente flash d'une console avec seulement 500 unités réparties
> entre notre entrepôt central et 30 magasins physiques. En 10 secondes, 80 000 utilisateurs arrivent sur la fiche produit et 5 000
> cliquent sur « Acheter » presque en même temps. Pendant ce temps, les ventes en caisse des magasins remontent vers notre SAP central
> toutes les quelques secondes. Comment empêcher le système de tomber, éviter de faire tomber SAP sous les requêtes, et surtout,
> éviter de vendre 540 consoles alors qu'il n'y en a que 500 ? »*

### Réponse modèle

SAP est conçu pour la cohérence transactionnelle et la comptabilité, pas pour supporter des milliers de requêtes concurrentes par seconde.
La solution repose sur trois axes :

1. **Protéger les lectures (CQRS et cache distribué).**
   - Le web et l'app ne consultent jamais directement SAP ni la base transactionnelle.
   - SAP et les caisses publient les changements de stock comme événements dans **Apache Kafka**. Une projection calcule
     l'Available-to-Promise (ATP) et l'écrit dans un cluster **Redis**. Ainsi, 80 000 requêtes simultanées sont absorbées avec des
     latences inférieures à 30 ms.

2. **Protéger SAP des pics d'écriture (*backpressure* et ingestion contrôlée).**
   - Quand 5 000 tentatives d'achat arrivent en quelques secondes, les commandes confirmées sont mises en file de façon asynchrone dans **Kafka**.
   - Un consommateur les envoie à SAP à un rythme contrôlé, par exemple 20 à 50 commandes par seconde, de sorte que le pic n'atteint jamais le cœur du système.

3. **Garantir zéro vente au-delà du stock (atomicité et marge de sécurité).**
   - **Exclusion mutuelle sans goulot d'étranglement :** le service de réservations évite les verrous distribués lourds. Il exécute une
     seule mise à jour conditionnelle en base qui crée une réservation temporaire (`SOFT`) avec expiration :
     `UPDATE inventory_stock SET reserved_qty = reserved_qty + 1 WHERE sku = ? AND center_id = ? AND (physical_qty - reserved_qty - safety_stock) >= 1`.
     Exactement une ligne change, ou la demande échoue par stock insuffisant.
   - **Marge de sécurité :** les unités de magasin portent une marge qui absorbe l'écart entre le moment où un client prend
     le produit sur l'étagère et celui où la caisse l'enregistre.

---

## Question 2 : cohérence distribuée et pannes au milieu d'une transaction

### Scénario proposé

> *« Passons au moment critique : l'utilisateur clique sur « Payer », notre service de réservations décompte la console en base et
> doit prévenir le orchestrateur de commandes et le moteur de paiement via Kafka. Entre le `commit` en base et l'envoi à Kafka, le pod
> Kubernetes redémarre suite à un pic de mémoire (`OOMKilled`). Que devient cette unité de stock, et comment concevez-vous le code
> Spring Boot pour que ce scénario soit impossible ? »*

### Réponse modèle

Si nous publiions directement dans Kafka depuis le code Java après l'enregistrement en base, nous subirions le problème de la
**double écriture** : l'unité serait décomptée en base, mais l'événement pourrait ne jamais atteindre Kafka, laissant la commande orpheline.

Pour rendre ce scénario impossible, nous utilisons le motif **outbox transactionnel + CDC (Change Data Capture)** :

1. **Persistance atomique dans une seule transaction (`@Transactional`) :**
   - Au lieu d'appeler `kafkaTemplate.send()` depuis le service, l'événement est écrit dans une table `outbox_events` **dans la même
     transaction locale** qui décompte `inventory_stock` et crée la ligne dans `stock_reservations`.

2. **Comportement déterministe face aux pannes :**
   - **Si le pod meurt avant le `COMMIT` :** la base annule toute la transaction. Le stock n'est pas décompté et l'événement n'est pas
     enregistré. Cohérence totale.
   - **Si le pod meurt juste après le `COMMIT` :** le stock est décompté, et l'événement est déjà enregistré de façon durable dans
     `outbox_events`.

3. **Publication garantie et idempotence :**
   - Un connecteur **Debezium** lit de façon asynchrone le journal de transactions de la base et publie les lignes de l'outbox dans
     **Kafka** dès que le système est de nouveau opérationnel.
   - CDC livre *au moins une fois*, donc un redémarrage peut renvoyer un message. Pour cette raison, tous les consommateurs appliquent une
     **idempotence stricte** : ils vérifient l'identifiant unique `eventId` dans une table `processed_events` avant d'exécuter toute logique métier.

---

## Question 3 : leadership technique, crise en production et exploitation

### Scénario proposé

> *« Mettez votre casquette de Tech Lead : le système est déjà en production. C'est le lundi des soldes et le directeur des
> opérations vous appelle, furieux : le système indique qu'il reste du stock en magasin, les clients achètent pour retrait en 2 heures,
> mais à l'arrivée, le personnel ne trouve pas les articles et nous annulons 12 % des commandes. Comment diagnostiquez-vous ce qui se
> passe en temps réel, quels changements techniques et de processus proposez-vous pour arrêter l'hémorragie aujourd'hui même, et comment
> organisez-vous l'équipe ? »*

### Réponse modèle

Dans une crise opérationnelle de cette ampleur, la priorité absolue n'est pas de chercher des coupables ni de refactoriser du code,
mais d'**arrêter la vague d'annulations en moins de 30 minutes** et de protéger l'expérience client. En tant que Tech Lead, j'assume
la responsabilité face aux opérations et j'agis sur quatre fronts.

### 1. Plan d'urgence immédiat (0–30 min : endiguer aujourd'hui)

- **Relever le stock de sécurité en magasin :** nous appliquons un seuil dynamique de visibilité en ligne. Si un magasin annonce
  1 ou 2 unités dans SAP, le web doit afficher le produit comme épuisé pour le retrait en magasin, et ne l'affiche que si `stock >= 3`.
  L'inventaire physique du commerce de détail subit toujours des pertes (vols, produits endommagés, articles qui circulent dans les
  paniers des clients, retours non traités) qu'une marge de 1 ou 2 unités n'absorbe pas.
- **Ajuster temporairement la promesse de livraison :** remplacer « Retrait en 2 heures » par « Retrait aujourd'hui après confirmation
  par SMS ou e-mail » dans les centres où les incidents sont les plus fréquents, afin que le client ne se déplace pas avant que le
  personnel ait confirmé le picking.

### 2. Diagnostic en temps réel (30–90 min : isoler la cause racine)

- **Segmenter par magasin et par SKU :** analyser si les 12 % touchent uniformément tout le réseau (ce qui indique une panne technique de
  synchronisation) ou se concentrent sur 4 ou 5 centres précis (ce qui indique un problème opérationnel de scan ou de clôture de caisse dans ces magasins).
- **Auditer le retard de consommation et les délais d'intégration :** examiner les métriques de Kafka et des connecteurs avec SAP et les
  caisses pour écarter un retard dans l'ingestion des ventes physiques ou des mouvements internes d'entrepôt.
- **Reconstruire des traces de bout en bout :** prendre 10 commandes annulées et reconstituer leur chronologie exacte (`stock dans Redis ->
  stock dans SAP -> dernière vente en caisse -> heure d'achat web -> heure de picking`) pour détecter si nous exposons des états SAP
  non vendables, comme de la marchandise *en transit*, *en exposition* ou *en attente de retour*.

### 3. Organisation de l'équipe (*war room* structurée)

Pour éviter le chaos où toute l'équipe touche la production en même temps, j'applique un protocole d'incident clair :

- **Tech Lead comme *Incident Commander* et bouclier métier :** je protège l'équipe du bruit extérieur et je rends compte toutes les
  30 minutes au directeur des opérations avec des données objectives d'évolution.
- **Sous-équipe A (2 ingénieurs, atténuation) :** ils ajustent le seuil de stock de sécurité et vérifient en production que la projection
  Redis reflète le changement sans affecter l'entrepôt central.
- **Sous-équipe B (2 ingénieurs, investigation et données) :** ils analysent les journaux de Kafka, la correspondance des états SAP et
  extraient les 10 traces d'audit.
- **Le reste de l'équipe :** poursuit les tâches planifiées du sprint sans interruption.

### 4. Clôture et post-mortem (à partir du lendemain)

- **Post-mortem sans coupable :** réunion conjointe de la technologie, des opérations et des responsables de magasin pour aligner la
  correspondance des états d'inventaire SAP.
- **Circuit breaker métier (automatiser la résilience) :** une règle automatique dans l'orchestrateur : si un magasin signale deux
  manquants consécutifs sur un même SKU, le système met cette référence en quarantaine pour le retrait dans ce centre jusqu'à ce qu'un
  responsable valide le comptage physique depuis son PDA. Dans ce dépôt, le même effet est obtenu avec la politique de quarantaine et
  la demande d'inventaire tournant (voir la [spécification fonctionnelle](specification-fonctionnelle.md), section 6.1).

| Phase | Action clé | Impact attendu |
|---|---|---|
| 0–30 min (contenir) | Relever le stock de sécurité à 3 unités pour l'inventaire en magasin. | Arrêt immédiat des ventes sur stock fantôme ou en panier. |
| 30–90 min (diagnostiquer) | Tracer 10 commandes en échec et examiner le retard caisse -> SAP -> Kafka. | Identifier s'il s'agit d'un décalage technique ou d'états mal mappés dans SAP. |
| Leadership | Rôle d'*Incident Commander* et points toutes les 30 min avec les opérations. | Rétablir la confiance du métier et éviter un travail chaotique sous pression. |
| Après l'incident | *Circuit breaker* automatique par magasin en cas de ruptures consécutives. | Protection autonome du client sans intervention manuelle. |
