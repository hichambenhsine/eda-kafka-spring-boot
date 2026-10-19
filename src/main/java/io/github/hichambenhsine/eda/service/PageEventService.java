package io.github.hichambenhsine.eda.service;

import io.github.hichambenhsine.eda.model.PageEvent;
import io.github.hichambenhsine.eda.model.PageEventSerde;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.WindowStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Date;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Business logic of the page tracking domain.
 *
 * <p>The class exposes the three functional beans of the application and keeps
 * the Kafka topology in a plain static method so that it can be tested in
 * isolation with {@code TopologyTestDriver}.</p>
 */
@Service
public class PageEventService {

    /** Store that holds the windowed counts and is queried by the dashboard. */
    public static final String COUNT_STORE = "count-store";

    /** Size of the tumbling window used for the analytics. */
    public static final Duration WINDOW_SIZE = Duration.ofSeconds(5);

    /** Visits shorter than or equal to this value are considered noise. */
    public static final long MIN_DURATION_MS = 100;

    /** Pages displayed by the dashboard. */
    public static final List<String> PAGES = List.of("P1", "P2");

    private static final Logger log = LoggerFactory.getLogger(PageEventService.class);

    private final AtomicLong userSequence = new AtomicLong();

    /**
     * Imperative flow: consumes events published on {@code T2} and writes them
     * to the application log.
     */
    @Bean
    public Consumer<PageEvent> pageEventConsumer() {
        return event -> log.info(
                "Received page event: page={}, user={}, date={}, duration={} ms",
                event.name(), event.user(), event.date(), event.duration());
    }

    /**
     * Continuous flow: generates one simulated visit per poll. The poller is
     * configured with a 200 ms delay in {@code application.properties}.
     */
    @Bean
    public Supplier<PageEvent> pageEventSupplier() {
        return () -> {
            ThreadLocalRandom random = ThreadLocalRandom.current();
            String page = PAGES.get(random.nextInt(PAGES.size()));
            String user = "user-" + userSequence.incrementAndGet();
            long duration = random.nextLong(50, 600);
            return new PageEvent(page, user, new Date(), duration);
        };
    }

    /**
     * Stream flow: filters short visits, counts them per page in five-second
     * tumbling windows and emits the result to {@code T4}.
     */
    @Bean
    public Function<KStream<String, PageEvent>, KStream<String, Long>> kStreamAnalytics() {
        return PageEventService::analyze;
    }

    /**
     * Registers the serde with the Kafka Streams binder. The binder inspects
     * the generic type of this bean and uses it as the inbound value serde for
     * the {@code KStream<String, PageEvent>} parameter.
     */
    @Bean
    public Serde<PageEvent> pageEventSerde() {
        return new PageEventSerde();
    }

    /**
     * Builds the analytics topology.
     *
     * <p>Kept static and independent from the functional bean so that the same
     * code can be driven directly by {@code TopologyTestDriver}.</p>
     *
     * @param events raw visits read from {@code T3}
     * @return windowed counts keyed by page name
     */
    public static KStream<String, Long> analyze(KStream<String, PageEvent> events) {
        return events
                .filter((key, event) -> event != null && event.duration() > MIN_DURATION_MS)
                .map((key, event) -> KeyValue.pair(event.name(), event))
                .groupByKey(Grouped.with(Serdes.String(), new PageEventSerde()))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(WINDOW_SIZE))
                .count(Materialized.<String, Long, WindowStore<Bytes, byte[]>>as(COUNT_STORE)
                        .withKeySerde(Serdes.String())
                        .withValueSerde(Serdes.Long()))
                .toStream()
                .map((windowedKey, count) -> KeyValue.pair(windowedKey.key(), count));
    }
}
