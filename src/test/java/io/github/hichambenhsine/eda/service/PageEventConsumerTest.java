package io.github.hichambenhsine.eda.service;

import io.github.hichambenhsine.eda.model.PageEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.cloud.stream.binder.test.InputDestination;
import org.springframework.cloud.stream.binder.test.TestChannelBinderConfiguration;
import org.springframework.context.annotation.Import;
import org.springframework.messaging.support.GenericMessage;

import java.time.Duration;
import java.util.Date;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that the {@code pageEventConsumer} functional bean receives events
 * through the binder and writes them to the application log.
 */
@SpringBootTest(properties = {
        "spring.cloud.function.definition=pageEventConsumer",
        "spring.cloud.stream.bindings.pageEventConsumer-in-0.destination=T2"
})
@Import(TestChannelBinderConfiguration.class)
@ExtendWith(OutputCaptureExtension.class)
class PageEventConsumerTest {

    @Autowired
    private InputDestination inputDestination;

    @Test
    void consumesPageEventsAndLogsTheirDetails(CapturedOutput output) throws InterruptedException {
        PageEvent event = new PageEvent("P2", "user-42", new Date(0L), 275);

        inputDestination.send(new GenericMessage<>(event), "T2");

        waitForLog(output, "Received page event");

        assertThat(output.getOut())
                .contains("Received page event")
                .contains("page=P2")
                .contains("user=user-42")
                .contains("duration=275 ms");
    }

    private void waitForLog(CapturedOutput output, String expected) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (!output.getOut().contains(expected) && System.nanoTime() < deadline) {
            Thread.sleep(50);
        }
    }
}
