[English](README.md) · [Español](README.es.md) · **Français**

# Orchestrateur de stock et de réservations OMS

Disponibilité de stock en temps réel, réservations temporaires au checkout, confirmation de paiement, récupération des manquants
au picking, délais maximaux d'expédition et d'allocation pour un système de gestion de commandes. Construit avec Java 25,
Spring Boot 4.2, PostgreSQL, Kafka et Redis, avec une architecture hexagonale vérifiée par des tests ArchUnit.

## Documentation

Les documents en anglais font référence. Les versions espagnole et française sont des traductions : en cas d'écart, la version anglaise prévaut.

| Document | English | Español | Français |
|---|---|---|---|
| Spécification fonctionnelle | [functional-specification.md](docs/en/functional-specification.md) | [especificacion-funcional.md](docs/es/especificacion-funcional.md) | [specification-fonctionnelle.md](docs/fr/specification-fonctionnelle.md) |
| Spécification technique | [technical-specification.md](docs/en/technical-specification.md) | [especificacion-tecnica.md](docs/es/especificacion-tecnica.md) | [specification-technique.md](docs/fr/specification-technique.md) |
| Architecture (ADR, C1–C4) | [architecture.md](docs/en/architecture.md) | [arquitectura.md](docs/es/arquitectura.md) | [architecture.md](docs/fr/architecture.md) |
| Diagrammes de séquence | [sequence-diagrams.md](docs/en/sequence-diagrams.md) | [diagramas-de-secuencia.md](docs/es/diagramas-de-secuencia.md) | [diagrammes-de-sequence.md](docs/fr/diagrammes-de-sequence.md) |
| Guide d'implémentation | [implementation-guide.md](docs/en/implementation-guide.md) | [guia-implementacion.md](docs/es/guia-implementacion.md) | [guide-implementation.md](docs/fr/guide-implementation.md) |
| Guide d'entretien (tech lead) | [interview-guide.md](docs/en/interview-guide.md) | [guia-entrevista.md](docs/es/guia-entrevista.md) | [guide-entretien.md](docs/fr/guide-entretien.md) |

Les diagrammes de `docs/` (`C1_Context.svg`, `C2_Containers.svg`, `C3_Components_Orchestrator.svg`, `oms-stock-orchestrator.dsl`)
décrivent la première conception et doivent être régénérés ; les diagrammes Mermaid du document d'architecture décrivent la conception actuelle.

## Modules

```text
oms-domain  <-  oms-application  <-  oms-infrastructure  <-  oms-bootstrap
```

Les contrats (schémas d'événements, AsyncAPI, Pact) se trouvent dans `contracts/`. Le connecteur Debezium de l'outbox est dans `deploy/debezium/`.

## Démarrage rapide

```bash
mvn test                      # tests unitaires, ArchUnit, de contrat et de nullabilité (sans Docker)
mvn verify                    # plus les tests d'intégration (Testcontainers : PostgreSQL 17, Kafka 4.1, Redis 7)

docker compose up -d --wait
mvn package -DskipTests
java -jar oms-bootstrap/target/oms-bootstrap-1.0.0-SNAPSHOT.jar --spring.profiles.active=local
```

Le profil `local` désactive l'authentification. Ne pas l'utiliser en dehors d'un poste de développement. L'ordre de construction étape
par étape, les critères d'acceptation et les écarts avec la spécification sont dans le [guide d'implémentation](docs/fr/guide-implementation.md).
