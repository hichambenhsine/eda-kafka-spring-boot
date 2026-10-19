package io.github.hichambenhsine.eda.service;

import io.github.hichambenhsine.eda.model.PageEvent;
import io.github.hichambenhsine.eda.model.PageEventSerde;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.WindowStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Date;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Drives the analytics topology with {@code TopologyTestDriver}, without a
 * broker. It validates the duration filter, the windowed count, the state
 * store content and the records published to T4.
 */
class PageEventTopologyTest {

    private static final long WINDOW_MILLIS = PageEventService.WINDOW_SIZE.toMillis();

    private TopologyTestDriver driver;
    private TestInputTopic<String, PageEvent> inputTopic;
    private TestOutputTopic<String, Long> outputTopic;

    @BeforeEach
    void setUp() {
        Properties properties = new Properties();
        properties.put(StreamsConfig.APPLICATION_ID_CONFIG, "eda-topology-test");
        properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        properties.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName());
        properties.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName());
        properties.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0L);
        properties.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 0);

        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, PageEvent> input = builder.stream(
                "T3", Consumed.with(Serdes.String(), new PageEventSerde()));
        KStream<String, Long> output = PageEventService.analyze(input);
        output.to("T4", Produced.with(Serdes.String(), Serdes.Long()));

        driver = new TopologyTestDriver(builder.build(), properties, Instant.EPOCH);
        inputTopic = driver.createInputTopic(
                "T3", new StringSerializer(), new PageEventSerde().serializer());
        outputTopic = driver.createOutputTopic(
                "T4", new StringDeserializer(), new LongDeserializer());
    }

    @AfterEach
    void tearDown() {
        if (driver != null) {
            driver.close();
        }
    }

    @Test
    void filtersShortVisitsAndCountsLongVisitsPerPage() {
        inputTopic.pipeInput("key-1", event("P1", 50), Instant.ofEpochMilli(1_000));
        assertThat(outputTopic.isEmpty())
                .as("A visit of 50 ms is below the threshold and must be filtered out")
                .isTrue();

        inputTopic.pipeInput("key-2", event("P1", 150), Instant.ofEpochMilli(2_000));
        assertThat(outputTopic.readKeyValue())
                .as("The first valid visit of P1 must emit a count of one")
                .isEqualTo(KeyValue.pair("P1", 1L));

        inputTopic.pipeInput("key-3", event("P1", 300), Instant.ofEpochMilli(3_000));
        assertThat(outputTopic.readKeyValue())
                .as("The second valid visit of P1 must update the count to two")
                .isEqualTo(KeyValue.pair("P1", 2L));

        inputTopic.pipeInput("key-4", event("P2", 101), Instant.ofEpochMilli(3_500));
        assertThat(outputTopic.readKeyValue())
                .as("P2 is counted independently")
                .isEqualTo(KeyValue.pair("P2", 1L));

        inputTopic.pipeInput("key-5", event("P2", 100), Instant.ofEpochMilli(3_700));
        assertThat(outputTopic.isEmpty())
                .as("A visit of exactly 100 ms is not strictly greater than the threshold")
                .isTrue();
    }

    @Test
    void writesToTheWindowStoreAndStartsANewWindowAfterFiveSeconds() {
        inputTopic.pipeInput("key-1", event("P1", 200), Instant.ofEpochMilli(1_000));
        inputTopic.pipeInput("key-2", event("P1", 200), Instant.ofEpochMilli(2_000));
        assertThat(outputTopic.readKeyValue()).isEqualTo(KeyValue.pair("P1", 1L));
        assertThat(outputTopic.readKeyValue()).isEqualTo(KeyValue.pair("P1", 2L));

        WindowStore<String, Long> store = driver.getWindowStore(PageEventService.COUNT_STORE);
        assertThat(store).isNotNull();

        try (KeyValueIterator<Windowed<String>, Long> windows =
                     store.fetchAll(Instant.EPOCH, Instant.ofEpochMilli(WINDOW_MILLIS))) {
            assertThat(windows.hasNext()).isTrue();
            KeyValue<Windowed<String>, Long> window = windows.next();
            assertThat(window.key.key()).isEqualTo("P1");
            assertThat(window.key.window().start()).isZero();
            assertThat(window.key.window().end()).isEqualTo(WINDOW_MILLIS);
            assertThat(window.value).isEqualTo(2L);
            assertThat(windows.hasNext()).isFalse();
        }

        inputTopic.pipeInput("key-3", event("P1", 300), Instant.ofEpochMilli(WINDOW_MILLIS + 1_000));
        assertThat(outputTopic.readKeyValue())
                .as("A record after the five-second boundary belongs to a new window")
                .isEqualTo(KeyValue.pair("P1", 1L));

        try (KeyValueIterator<Windowed<String>, Long> windows =
                     store.fetchAll(Instant.ofEpochMilli(WINDOW_MILLIS), Instant.ofEpochMilli(WINDOW_MILLIS * 2))) {
            assertThat(windows.hasNext()).isTrue();
            KeyValue<Windowed<String>, Long> window = windows.next();
            assertThat(window.key.key()).isEqualTo("P1");
            assertThat(window.key.window().start()).isEqualTo(WINDOW_MILLIS);
            assertThat(window.value).isEqualTo(1L);
            assertThat(windows.hasNext()).isFalse();
        }
    }

    private PageEvent event(String page, long duration) {
        return new PageEvent(page, "user-test", new Date(0L), duration);
    }
}
