### Core-Pulse Tech Stack Overview

`core-pulse` is an event-driven telemetry ingestion and aggregation system designed for high throughput. Below is a quick breakdown of the core technologies implemented across the project.

---

### Core Frameworks & Languages

- **`Java 25`**: Core programming language leveraging modern features such as immutable `record` types, unnamed pattern variables (`_`), and enhanced concurrency.
- **`Spring Boot 4.1.2`**: Primary application framework providing dependency injection, embedded web runtime, and configuration management across microservices.
- **`Spring Web (MVC)`**: Exposes RESTful endpoints for metric ingestion (`POST /api/metrics`) and device statistics reporting (`GET /api/statistics/device-message-counts`).
- **`Spring for Apache Kafka`**: Handles event-driven messaging, producer/consumer abstractions, error handling (`DefaultErrorHandler`), retry policies (`FixedBackOff`), and dead-letter publishing (`DeadLetterPublishingRecoverer`).

---

### Messaging & Storage

- **`Apache Kafka (KRaft Mode)`**: High-throughput distributed event streaming broker used for partitioning telemetry data by `deviceId` on the `core-pulse-telemetry` topic without external Zookeeper dependencies.
- **`In-Memory Concurrent State`**: Utilizes `ConcurrentHashMap` and `LongAdder` for thread-safe, lock-free telemetry counters and device snapshots.

---

### Build, CI/CD & Infrastructure

- **`Gradle 9.8.2` (Kotlin DSL)**: Multi-module build tool managing project dependencies, packaging (`bootJar`), and Java toolchain enforcement.
- **`Docker & Docker Compose`**: Orchestrates local infrastructure services, including multi-broker Kafka clusters and CI runtime.
- **`Jenkins CI`**: Pipeline automation (`Jenkinsfile`) for continuous integration, multi-stage testing, and artifact verification using JDK 25.
- **`Project Lombok`**: Reduces boilerplate annotations (e.g., `@Slf4j`) for logging and component management.

---

### Testing Stack

- **`JUnit 5 (Jupiter)`**: Core unit and parameterized test execution framework.
- **`AssertJ`**: Fluent assertion library for readable test validations.
- **`Mockito`**: Mocking framework for isolating unit tests.
- **`Spring Kafka Test & EmbeddedKafka`**: In-memory Kafka broker testing framework for integration tests.