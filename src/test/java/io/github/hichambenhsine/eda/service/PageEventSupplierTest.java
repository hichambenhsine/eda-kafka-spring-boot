package io.github.hichambenhsine.eda.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.hichambenhsine.eda.model.PageEvent;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.cloud.stream.binder.test.OutputDestination;
import org.springframework.cloud.stream.binder.test.TestChannelBinderConfiguration;
import org.springframework.context.annotation.Import;
import org.springframework.messaging.Message;

import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies the simulated traffic supplier, both through the binder and as a
 * plain function.
 */
@SpringBootTest(properties = {
        "spring.cloud.function.definition=pageEventSupplier",
        "spring.cloud.stream.bindings.pageEventSupplier-out-0.destination=T3",
        "spring.cloud.stream.bindings.pageEventSupplier-out-0.producer.poller.fixed-delay=100"
})
@Import(TestChannelBinderConfiguration.class)
class PageEventSupplierTest {

    @Autowired
    private OutputDestination outputDestination;

    @Autowired
    private PageEventService pageEventService;

    @Test
    void supplierIsPolledAndPublishesToT3() throws Exception {
        Message<byte[]> message = outputDestination.receive(5000, "T3");
        assertThat(message).as("The polled supplier should publish a PageEvent to T3").isNotNull();

        PageEvent event = new ObjectMapper()
                .findAndRegisterModules()
                .readValue(message.getPayload(), PageEvent.class);

        assertValidEvent(event);
    }

    @Test
    void supplierGeneratesValidPageEvents() {
        Supplier<PageEvent> supplier = pageEventService.pageEventSupplier();

        PageEvent first = supplier.get();
        PageEvent second = supplier.get();

        assertValidEvent(first);
        assertValidEvent(second);
        assertThat(second.user()).isNotEqualTo(first.user());
    }

    private void assertValidEvent(PageEvent event) {
        assertThat(PageEventService.PAGES).contains(event.name());
        assertThat(event.user()).startsWith("user-");
        assertThat(event.date()).isNotNull();
        assertThat(event.duration()).isBetween(50L, 599L);
    }
}
