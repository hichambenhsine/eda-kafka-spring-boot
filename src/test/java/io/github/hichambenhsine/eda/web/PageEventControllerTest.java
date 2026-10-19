package io.github.hichambenhsine.eda.web;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.hichambenhsine.eda.model.PageEvent;
import io.github.hichambenhsine.eda.service.PageEventService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.cloud.stream.binder.kafka.streams.InteractiveQueryService;
import org.springframework.cloud.stream.binder.test.OutputDestination;
import org.springframework.cloud.stream.binder.test.TestChannelBinderConfiguration;
import org.springframework.context.annotation.Import;
import org.springframework.messaging.Message;
import org.springframework.test.web.servlet.MockMvc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Verifies the REST entry point against the in-JVM test binder.
 */
@SpringBootTest(properties = {
        "spring.cloud.function.definition=",
        "spring.autoconfigure.exclude="
                + "org.springframework.cloud.stream.binder.kafka.streams.function.KafkaStreamsFunctionAutoConfiguration"
})
@AutoConfigureMockMvc
@Import(TestChannelBinderConfiguration.class)
class PageEventControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private OutputDestination outputDestination;

    @MockBean
    private InteractiveQueryService interactiveQueryService;

    @Test
    void publishSendsThePageEventToTheRequestedTopic() throws Exception {
        mockMvc.perform(get("/publish")
                        .param("name", "P1")
                        .param("topic", "T2"))
                .andExpect(status().isOk())
                .andExpect(content().string(containsString("P1")))
                .andExpect(content().string(containsString("T2")));

        Message<byte[]> message = outputDestination.receive(2000, "T2");
        assertThat(message).as("The event should be published to T2").isNotNull();

        PageEvent event = new ObjectMapper()
                .findAndRegisterModules()
                .readValue(message.getPayload(), PageEvent.class);

        assertThat(event.name()).isEqualTo("P1");
        assertThat(event.user()).startsWith("manual-");
        assertThat(event.date()).isNotNull();
        assertThat(event.duration()).isGreaterThan(PageEventService.MIN_DURATION_MS);
    }
}
