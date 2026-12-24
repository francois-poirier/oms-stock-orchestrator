**English** · [Español](README.es.md) · [Français](README.fr.md)

# OMS Stock & Reservation Orchestrator

Real-time stock availability, temporary reservations at checkout, payment confirmation, short-pick recovery, shipment
and allocation timeouts for an order management system. Built with Java 25, Spring Boot 4.2, PostgreSQL, Kafka and Redis,
using a hexagonal architecture verified by ArchUnit tests.

## Documentation

The English documents are the reference. The Spanish and French versions are translations: if they diverge, the English
version wins.

| Document | English | Español | Français |
|---|---|---|---|
| Functional specification | [functional-specification.md](docs/en/functional-specification.md) | [especificacion-funcional.md](docs/es/especificacion-funcional.md) | [specification-fonctionnelle.md](docs/fr/specification-fonctionnelle.md) |
| Technical specification | [technical-specification.md](docs/en/technical-specification.md) | [especificacion-tecnica.md](docs/es/especificacion-tecnica.md) | [specification-technique.md](docs/fr/specification-technique.md) |
| Architecture (ADRs, C1–C4) | [architecture.md](docs/en/architecture.md) | [arquitectura.md](docs/es/arquitectura.md) | [architecture.md](docs/fr/architecture.md) |
| Sequence diagrams | [sequence-diagrams.md](docs/en/sequence-diagrams.md) | [diagramas-de-secuencia.md](docs/es/diagramas-de-secuencia.md) | [diagrammes-de-sequence.md](docs/fr/diagrammes-de-sequence.md) |
| Implementation guide | [implementation-guide.md](docs/en/implementation-guide.md) | [guia-implementacion.md](docs/es/guia-implementacion.md) | [guide-implementation.md](docs/fr/guide-implementation.md) |
| Interview guide (tech lead) | [interview-guide.md](docs/en/interview-guide.md) | [guia-entrevista.md](docs/es/guia-entrevista.md) | [guide-entretien.md](docs/fr/guide-entretien.md) |

Diagrams in `docs/` (`C1_Context.svg`, `C2_Containers.svg`, `C3_Components_Orchestrator.svg`, `oms-stock-orchestrator.dsl`)
describe the first design and need regenerating; the Mermaid diagrams in the architecture document describe the current one.

## Modules

```text
oms-domain  <-  oms-application  <-  oms-infrastructure  <-  oms-bootstrap
```

Contracts (event schemas, AsyncAPI, Pact) are in `contracts/`. The Debezium outbox connector is in `deploy/debezium/`.

## Quick start

```bash
mvn test                      # unit, ArchUnit, contract and nullness tests (no Docker needed)
mvn verify                    # also integration tests (Testcontainers: PostgreSQL 17, Kafka 4.1, Redis 7)

docker compose up -d --wait
mvn package -DskipTests
java -jar oms-bootstrap/target/oms-bootstrap-1.0.0-SNAPSHOT.jar --spring.profiles.active=local
```

The `local` profile disables authentication. Do not use it outside a developer machine. Step-by-step build order, acceptance
criteria and differences from the specification are in the [implementation guide](docs/en/implementation-guide.md).
