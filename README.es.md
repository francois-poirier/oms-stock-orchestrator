[English](README.md) · **Español** · [Français](README.fr.md)

# Orquestador de Stock y Reservas OMS

Disponibilidad de stock en tiempo real, reservas temporales en el checkout, confirmación de pagos, recuperación de faltantes
en picking, y tiempos máximos de envío y de asignación para un sistema de gestión de pedidos. Construido con Java 25,
Spring Boot 4.2, PostgreSQL, Kafka y Redis, con una arquitectura hexagonal verificada por pruebas ArchUnit.

## Documentación

Los documentos en inglés son la referencia. Las versiones en español y francés son traducciones: si divergen, prevalece la versión inglesa.

| Documento | English | Español | Français |
|---|---|---|---|
| Especificación funcional | [functional-specification.md](docs/en/functional-specification.md) | [especificacion-funcional.md](docs/es/especificacion-funcional.md) | [specification-fonctionnelle.md](docs/fr/specification-fonctionnelle.md) |
| Especificación técnica | [technical-specification.md](docs/en/technical-specification.md) | [especificacion-tecnica.md](docs/es/especificacion-tecnica.md) | [specification-technique.md](docs/fr/specification-technique.md) |
| Arquitectura (ADR, C1–C4) | [architecture.md](docs/en/architecture.md) | [arquitectura.md](docs/es/arquitectura.md) | [architecture.md](docs/fr/architecture.md) |
| Diagramas de secuencia | [sequence-diagrams.md](docs/en/sequence-diagrams.md) | [diagramas-de-secuencia.md](docs/es/diagramas-de-secuencia.md) | [diagrammes-de-sequence.md](docs/fr/diagrammes-de-sequence.md) |
| Guía de implementación | [implementation-guide.md](docs/en/implementation-guide.md) | [guia-implementacion.md](docs/es/guia-implementacion.md) | [guide-implementation.md](docs/fr/guide-implementation.md) |
| Guía de entrevista (tech lead) | [interview-guide.md](docs/en/interview-guide.md) | [guia-entrevista.md](docs/es/guia-entrevista.md) | [guide-entretien.md](docs/fr/guide-entretien.md) |

Los diagramas de `docs/` (`C1_Context.svg`, `C2_Containers.svg`, `C3_Components_Orchestrator.svg`, `oms-stock-orchestrator.dsl`)
describen el primer diseño y deben regenerarse; los diagramas Mermaid del documento de arquitectura describen el diseño actual.

## Módulos

```text
oms-domain  <-  oms-application  <-  oms-infrastructure  <-  oms-bootstrap
```

Los contratos (esquemas de eventos, AsyncAPI, Pact) están en `contracts/`. El conector Debezium del outbox está en `deploy/debezium/`.

## Inicio rápido

```bash
mvn test                      # pruebas unitarias, ArchUnit, de contrato y de nulabilidad (sin Docker)
mvn verify                    # además, pruebas de integración (Testcontainers: PostgreSQL 17, Kafka 4.1, Redis 7)

docker compose up -d --wait
mvn package -DskipTests
java -jar oms-bootstrap/target/oms-bootstrap-1.0.0-SNAPSHOT.jar --spring.profiles.active=local
```

El perfil `local` desactiva la autenticación. No lo uses fuera de un equipo de desarrollo. El orden de construcción paso a paso, los
criterios de aceptación y las diferencias con la especificación están en la [guía de implementación](docs/es/guia-implementacion.md).
