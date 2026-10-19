package io.github.hichambenhsine.eda.web;

import io.github.hichambenhsine.eda.model.PageEvent;
import io.github.hichambenhsine.eda.service.PageEventService;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.stream.binder.kafka.streams.InteractiveQueryService;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

/**
 * HTTP entry points of the application.
 *
 * <p>{@code /publish} exercises the imperative flow through {@link StreamBridge}.
 * {@code /analytics} exposes the Kafka Streams state store as a Server-Sent
 * Events stream consumed by the dashboard.</p>
 */
@RestController
public class PageEventController {

    private static final Logger log = LoggerFactory.getLogger(PageEventController.class);
    private static final Duration REFRESH_INTERVAL = Duration.ofSeconds(1);

    private final StreamBridge streamBridge;
    private final InteractiveQueryService interactiveQueryService;
    private final AtomicLong manualUserSequence = new AtomicLong();

    public PageEventController(StreamBridge streamBridge, InteractiveQueryService interactiveQueryService) {
        this.streamBridge = streamBridge;
        this.interactiveQueryService = interactiveQueryService;
    }

    /**
     * Publishes a manually triggered visit to the requested Kafka topic.
     *
     * @param name  page identifier, for example {@code P1}
     * @param topic destination topic, for example {@code T2}
     * @return a human readable confirmation displayed by the dashboard
     */
    @GetMapping("/publish")
    public String publish(@RequestParam String name, @RequestParam String topic) {
        long duration = ThreadLocalRandom.current().nextLong(150, 600);
        PageEvent event = new PageEvent(
                name,
                "manual-" + manualUserSequence.incrementAndGet(),
                new Date(),
                duration);

        boolean sent = streamBridge.send(topic, event);
        log.info("Published page event to {}: {} (accepted={})", topic, event, sent);

        return "Published " + event + " to " + topic;
    }

    /**
     * Streams the current windowed counts to the browser once per second.
     *
     * <p>The state store can be unavailable while Kafka Streams is starting or
     * rebalancing. In that case an empty map is returned so the SSE connection
     * stays open and the dashboard simply renders zeroes.</p>
     */
    @GetMapping(value = "/analytics", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<Map<String, Long>> analytics() {
        return Flux.interval(REFRESH_INTERVAL)
                .map(tick -> readWindowCounts());
    }

    private Map<String, Long> readWindowCounts() {
        try {
            ReadOnlyWindowStore<String, Long> store = interactiveQueryService.getQueryableStore(
                    PageEventService.COUNT_STORE, QueryableStoreTypes.windowStore());

            Instant to = Instant.now();
            Instant from = to.minus(PageEventService.WINDOW_SIZE);
            Map<String, Long> counts = new LinkedHashMap<>();

            for (String page : PageEventService.PAGES) {
                long count = 0;
                try (WindowStoreIterator<Long> windows = store.fetch(page, from, to)) {
                    while (windows.hasNext()) {
                        count = windows.next().value;
                    }
                }
                counts.put(page, count);
            }
            return counts;
        } catch (InvalidStateStoreException ex) {
            log.debug("State store {} is not queryable yet: {}", PageEventService.COUNT_STORE, ex.getMessage());
            return Map.of();
        } catch (RuntimeException ex) {
            log.warn("Could not query state store {}: {}", PageEventService.COUNT_STORE, ex.getMessage());
            return Map.of();
        }
    }
}
