# Real-Time Page Analytics with Kafka Streams

[![Java](https://img.shields.io/badge/Java-21-orange?logo=openjdk&logoColor=white)](https://openjdk.org/projects/jdk/21/)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.2.5-6DB33F?logo=springboot&logoColor=white)](https://spring.io/projects/spring-boot)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.6-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Tests](https://img.shields.io/badge/tests-6%20passing-brightgreen)](#tests)
[![License](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

An event-driven Spring Boot application that counts simulated page visits in five-second tumbling
windows and pushes the result to a live dashboard over Server-Sent Events. Kafka is the transport,
Kafka Streams owns the aggregation, and the web layer reads the materialized state store through
interactive queries.

## Architecture

1. A `Supplier<PageEvent>` bean is polled every 200 ms and publishes simulated traffic to `T3`.
2. Kafka Streams consumes `T3`, drops visits with `duration <= 100`, keys by page name, counts them
   in a five-second window, materializes `count-store` and writes the result to `T4`.
3. `GET /publish` sends manual events to `T2` through `StreamBridge`; a `Consumer<PageEvent>` logs them.
4. `GET /analytics` queries `count-store` every second and streams `{"P1":12,"P2":9}` to the dashboard.

| Topic         | Purpose                                        |
|---------------|------------------------------------------------|
| `T2`          | Manual events from the REST endpoint           |
| `T3`          | Simulated traffic consumed by Kafka Streams    |
| `T4`          | Aggregated window counts                       |
| `count-store` | Materialized state store used by `/analytics`  |

## Tech stack

Java 21, Spring Boot 3.2.5, Spring Cloud 2023.0.1, Spring Cloud Stream, Kafka Streams, Confluent
Platform 7.5.0 (Docker Compose), Smoothie Charts, JUnit 5 and the Spring Cloud Stream test binder.

## Run

Prerequisites: Java 21, Maven 3.8+ and Docker Compose.

```bash
docker compose up -d --wait
mvn spring-boot:run
```

Open <http://localhost:8080>. The chart and counters start moving after the stream is running.

```bash
# Publish a manual event to T2
curl "http://localhost:8080/publish?name=P1&topic=T2"

# Inspect the SSE feed
curl -N "http://localhost:8080/analytics"
```

Stop the application with `Ctrl+C` and the broker with `docker compose down`.

## API

| Endpoint                          | Description                                  |
|-----------------------------------|----------------------------------------------|
| `GET /`                           | Live dashboard                               |
| `GET /publish?name={page}&topic=T2` | Publish a `PageEvent`                      |
| `GET /analytics`                  | SSE stream of windowed counts, one per second |

## Tests

```bash
mvn clean test
```

The suite runs without Docker. `PageEventControllerTest` covers `/publish`, the consumer and
supplier tests cover the bindings, and `PageEventTopologyTest` drives the topology with
`TopologyTestDriver` to verify filtering, windowed counts, `count-store` and `T4`.

## Configuration

Key settings in `src/main/resources/application.properties`:

| Property | Value |
|----------|-------|
| `spring.cloud.function.definition` | `pageEventConsumer;pageEventSupplier;kStreamAnalytics` |
| `pageEventConsumer-in-0.destination` | `T2` |
| `pageEventSupplier-out-0.destination` | `T3` (poller fixed delay 200 ms) |
| `kStreamAnalytics-in-0.destination` | `T3` |
| `kStreamAnalytics-out-0.destination` | `T4` |
| `commit.interval.ms` | `1000` |
| `statestore.cache.max.bytes` | `0` (immediate visibility) |
| `spring.mvc.async.request-timeout` | `-1` (keeps SSE open) |

## Project layout

- `src/main/java/.../model` — `PageEvent` record and JSON serde
- `src/main/java/.../service` — functional beans and the streams topology
- `src/main/java/.../web` — publish and analytics controller
- `src/main/resources` — configuration and the dashboard
- `src/test/java` — controller, binding and topology tests
- `docker-compose.yml` — Zookeeper and Kafka broker
- `docs/class-diagram.mmd` — UML class diagram

## Screenshots

![Dashboard with live page counters and Kafka Streams chart](docs/screenshots/dashboard.png)

![Server-Sent Events feed exposing windowed counts](docs/screenshots/analytics.png)

## License

Released under the [MIT License](LICENSE).
