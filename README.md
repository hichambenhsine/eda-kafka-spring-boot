# Real-Time Page Analytics with Kafka Streams

An event-driven Spring Boot application that ingests simulated page visits, aggregates them in
five-second tumbling windows, and renders the result in a live dashboard. Apache Kafka is the
backbone; Spring Cloud Stream wires the functional beans to topics; Kafka Streams performs the
windowed aggregation and exposes it through an interactive query; Server-Sent Events push the
current counters to the browser once per second.

## Domain context

A content platform tracks every page visit as a `PageEvent`:

| Field      | Meaning                                      |
|------------|----------------------------------------------|
| `name`     | page identifier (`P1`, `P2`)                 |
| `user`     | visitor identifier                           |
| `date`     | instant at which the visit was recorded      |
| `duration` | time spent on the page, in milliseconds      |

Product and operations teams want to know, almost immediately, how many meaningful visits each
page receives. A visit shorter than 100 ms is considered noise (a bounce or a prefetch) and must
not influence the counters.

## The problem with a naive design

The straightforward implementation is a REST endpoint that stores events in memory and computes
counts on each dashboard request. It breaks down quickly:

- The web tier and the aggregation share a single process, so neither can scale or restart
  independently.
- Counts are recomputed from an unbounded collection on every poll, and the result is not
  consistent across application instances.
- There is no durable log: a crash loses the recent traffic and there is no replay.
- Polling the REST endpoint repeatedly wastes requests and cannot push changes as they happen.

## How the event-driven design resolves it

Kafka becomes the source of truth and decouples the producers from the consumers:

1. **Ingestion.** A `Supplier<PageEvent>` bean is polled every 200 ms by Spring Cloud Stream and
   writes simulated traffic to `T3`. A REST endpoint also publishes manual events to `T2` through
   `StreamBridge`.
2. **Consumption.** A `Consumer<PageEvent>` bean reads `T2` and logs each manual event, which
   demonstrates the request/response side of the architecture.
3. **Stream processing.** A `Function<KStream<String, PageEvent>, KStream<String, Long>>` bean
   consumes `T3`, filters visits with `duration > 100`, keys events by page name, groups them into
   five-second tumbling windows and counts them. Results are written to `T4` and materialized in
   the `count-store` state store.
4. **Serving.** The dashboard calls `/analytics`, an SSE endpoint that queries `count-store` every
   second through `InteractiveQueryService` and pushes a JSON map such as `{"P1":12,"P2":9}`.
   While the store is rebalancing, the endpoint returns an empty map instead of failing, so the
   stream stays open.

Because Kafka Streams materializes the window counts, the aggregation is fault tolerant, replayable
and independent from the web layer. Because the dashboard uses interactive queries rather than a
second consumer group, it reads the exact state of the running topology without duplicating work.

### Topology

```
                +-------------------+
   REST /publish| StreamBridge      |----> T2 ----> pageEventConsumer (log)
                +-------------------+

                +-------------------+                    +--------------------------+
                | Supplier (200 ms) |----> T3 ---------->| kStreamAnalytics         |
                +-------------------+                    |  filter duration > 100   |
                                                         |  keyBy page name         |
                                                         |  5 s tumbling window     |
                                                         |  count -> count-store    |
                                                         +-----------+--------------+
                                                                     |
                                                                     +----> T4
                                                                     |
                                                  /analytics <--- interactive query
                                                                     |
                                                             SSE (1 s) -> index.html
```

## Project structure

```
eda-kafka-spring-boot/
|-- docker-compose.yml                 Zookeeper and Kafka broker (Confluent 7.5.0)
|-- pom.xml                            Spring Boot 3.2.5, Spring Cloud 2023.0.1, Java 21
|-- docs/
|   |-- class-diagram.mmd              Mermaid class diagram
|   `-- screenshots/                   Dashboard captures
`-- src/
    |-- main/
    |   |-- java/io/github/hichambenhsine/eda/
    |   |   |-- EdaKafkaSpringBootApplication.java
    |   |   |-- model/
    |   |   |   |-- PageEvent.java
    |   |   |   `-- PageEventSerde.java
    |   |   |-- service/
    |   |   |   `-- PageEventService.java
    |   |   `-- web/
    |   |       `-- PageEventController.java
    |   `-- resources/
    |       |-- application.properties
    |       `-- static/index.html
    `-- test/java/io/github/hichambenhsine/eda/
        |-- service/
        |   |-- PageEventConsumerTest.java
        |   |-- PageEventSupplierTest.java
        |   `-- PageEventTopologyTest.java
        `-- web/
            `-- PageEventControllerTest.java
```

The UML class diagram is available at [docs/class-diagram.mmd](docs/class-diagram.mmd).

## Prerequisites

- Java 21
- Maven 3.8+
- Docker with Docker Compose

## Build and test

The tests use the Spring Cloud Stream test binder and `TopologyTestDriver`; they do not require a
running broker.

```bash
mvn clean test
```

| Test                                | What it verifies                                                        |
|-------------------------------------|-------------------------------------------------------------------------|
| `PageEventControllerTest`           | `/publish` sends the event to the requested topic through `StreamBridge` |
| `PageEventConsumerTest`             | The `T2` consumer receives events and logs their details                 |
| `PageEventSupplierTest`             | The polled supplier produces valid events on `T3`                        |
| `PageEventTopologyTest`             | Filtering, windowed counting, `count-store` contents and `T4` output     |

## Run the application

Start the broker first and wait until both containers are healthy:

```bash
docker compose up -d --wait
```

Start the Spring Boot application:

```bash
mvn spring-boot:run
```

Open the dashboard at <http://localhost:8080>. The simulator starts publishing immediately, so the
chart and the counters begin to move after a few seconds.

To publish a manual event:

```bash
curl "http://localhost:8080/publish?name=P1&topic=T2"
```

To inspect the SSE feed:

```bash
curl -N "http://localhost:8080/analytics"
```

Expected output consists of one event per second:

```
data:{"P1":14,"P2":9}

data:{"P1":11,"P2":13}
```

Stop the application with `Ctrl+C`. The Kafka containers can be stopped with:

```bash
docker compose down
```

## Configuration

The relevant settings live in `src/main/resources/application.properties`:

| Property                                                              | Purpose                                      |
|-----------------------------------------------------------------------|----------------------------------------------|
| `spring.cloud.function.definition`                                    | Activates the consumer, supplier and stream  |
| `spring.cloud.stream.bindings.pageEventConsumer-in-0.destination`     | Manual events topic (`T2`)                   |
| `spring.cloud.stream.bindings.pageEventSupplier-out-0.destination`    | Simulated traffic topic (`T3`)               |
| `spring.cloud.stream.bindings.pageEventSupplier-out-0.producer.poller.fixed-delay` | 200 ms polling interval           |
| `spring.cloud.stream.bindings.kStreamAnalytics-in-0.destination`      | Stream input topic (`T3`)                    |
| `spring.cloud.stream.bindings.kStreamAnalytics-out-0.destination`     | Aggregated output topic (`T4`)               |
| `spring.cloud.stream.kafka.streams.binder.configuration.commit.interval.ms` | 1 s commit interval for fresh queries  |
| `spring.cloud.stream.kafka.streams.binder.configuration.statestore.cache.max.bytes` | Disables caching so updates are visible immediately |

The dashboard chart is fed by the continuous `T3` simulator. Manual events published to `T2` are
handled by the logging consumer and are intentionally kept separate from the analytics flow.

## Screenshots

### Dashboard

Live page counters, the five-second window chart and the manual publish controls, captured against
a running broker.

![Dashboard with live page counters and Kafka Streams chart](docs/screenshots/dashboard.png)

### Live analytics feed

The `/analytics` endpoint streaming one JSON map per second from the `count-store` state store.

![Server-Sent Events feed exposing windowed counts](docs/screenshots/analytics.png)
