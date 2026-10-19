package io.github.hichambenhsine.eda.model;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

import java.io.IOException;

/**
 * JSON serde for {@link PageEvent} values used by Kafka Streams.
 *
 * <p>Kafka Streams needs a concrete value serde for both the input topic and
 * the state store internals. Relying on the default serde can produce runtime
 * serialization failures, therefore this serde is registered as a bean and
 * used explicitly in the topology.</p>
 */
public class PageEventSerde implements Serde<PageEvent> {

    private static final ObjectMapper MAPPER = new ObjectMapper().findAndRegisterModules();

    @Override
    public Serializer<PageEvent> serializer() {
        return (topic, data) -> {
            if (data == null) {
                return null;
            }
            try {
                return MAPPER.writeValueAsBytes(data);
            } catch (JsonProcessingException ex) {
                throw new SerializationException("Could not serialize page event for topic " + topic, ex);
            }
        };
    }

    @Override
    public Deserializer<PageEvent> deserializer() {
        return (topic, data) -> {
            if (data == null) {
                return null;
            }
            try {
                return MAPPER.readValue(data, PageEvent.class);
            } catch (IOException ex) {
                throw new SerializationException("Could not deserialize page event from topic " + topic, ex);
            }
        };
    }
}
