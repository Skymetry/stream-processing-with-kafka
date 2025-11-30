package com.esgi.kafka.serde;

import com.esgi.kafka.model.ConnectionEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.OffsetDateTime;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests unitaires pour la sérialisation/désérialisation JSON des ConnectionEvent
 */
class JsonSerdeTest {

    private JsonSerializer<ConnectionEvent> serializer;
    private JsonDeserializer<ConnectionEvent> deserializer;

    @BeforeEach
    void setUp() {
        serializer = new JsonSerializer<>();
        deserializer = new JsonDeserializer<>(ConnectionEvent.class);
    }

    @Test
    void shouldSerializeAndDeserializeConnectionEvent() {
        // Given
        var event = new ConnectionEvent(
                UUID.randomUUID().toString(),
                "John",
                "Doe",
                OffsetDateTime.now()
        );

        // When
        var serialized = serializer.serialize("test-topic", event);
        var deserialized = deserializer.deserialize("test-topic", serialized);

        // Then
        assertThat(deserialized).isNotNull();
        assertThat(deserialized.id()).isEqualTo(event.id());
        assertThat(deserialized.firstName()).isEqualTo(event.firstName());
        assertThat(deserialized.lastName()).isEqualTo(event.lastName());
        assertThat(deserialized.timestamp()).isEqualTo(event.timestamp());
    }

    @Test
    void shouldHandleNullValues() {
        // When
        var serialized = serializer.serialize("test-topic", null);
        var deserialized = deserializer.deserialize("test-topic", null);

        // Then
        assertThat(serialized).isNull();
        assertThat(deserialized).isNull();
    }

    @Test
    void shouldSerializeToValidJson() {
        // Given
        var event = new ConnectionEvent(
                "123e4567-e89b-12d3-a456-426614174000",
                "Alice",
                "Smith",
                OffsetDateTime.parse("2025-11-30T10:15:30+01:00")
        );

        // When
        var serialized = serializer.serialize("test-topic", event);
        var json = new String(serialized);

        // Then
        assertThat(json).contains("\"_id\"");
        assertThat(json).contains("\"firstName\":\"Alice\"");
        assertThat(json).contains("\"lastName\":\"Smith\"");
        assertThat(json).contains("\"timestamp\"");
    }
}
