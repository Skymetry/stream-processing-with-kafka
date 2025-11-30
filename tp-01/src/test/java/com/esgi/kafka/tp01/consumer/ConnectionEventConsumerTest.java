package com.esgi.kafka.tp01.consumer;

import com.esgi.kafka.model.ConnectionEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests unitaires pour ConnectionEventConsumer
 * Teste la classe réelle avec injection de MockConsumer
 */
class ConnectionEventConsumerTest {

    private static final String TOPIC = "connection-events";
    private static final TopicPartition PARTITION_0 = new TopicPartition(TOPIC, 0);

    private MockConsumer<String, ConnectionEvent> mockConsumer;
    private ConnectionEventConsumer consumer;

    @BeforeEach
    void setUp() {
        mockConsumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mockConsumer.assign(Collections.singletonList(PARTITION_0));

        // Initialiser les offsets
        HashMap<TopicPartition, Long> beginningOffsets = new HashMap<>();
        beginningOffsets.put(PARTITION_0, 0L);
        mockConsumer.updateBeginningOffsets(beginningOffsets);

        // Injection du MockConsumer dans ConnectionEventConsumer
        consumer = new ConnectionEventConsumer(mockConsumer);
    }

    @Test
    void shouldConsumeMessageWithCorrectKey() {
        // Given
        var key = "John-Doe";
        var event = new ConnectionEvent(
                UUID.randomUUID().toString(),
                "John",
                "Doe",
                OffsetDateTime.now()
        );

        mockConsumer.addRecord(new ConsumerRecord<>(TOPIC, 0, 0L, key, event));

        // When - Utilise la vraie méthode poll de ConnectionEventConsumer
        List<ConnectionEvent> events = consumer.poll(Duration.ofMillis(100));

        // Then - Vérifie que le consumer a bien retourné l'événement
        assertThat(events).hasSize(1);
        ConnectionEvent consumedEvent = events.get(0);
        assertThat(consumedEvent).isNotNull();
        assertThat(consumedEvent.firstName()).isEqualTo("John");
        assertThat(consumedEvent.lastName()).isEqualTo("Doe");
        assertThat(consumedEvent.id()).isEqualTo(event.id());
    }

    @Test
    void shouldConsumeMultipleMessages() {
        // Given
        for (var i = 0; i < 5; i++) {
            var event = new ConnectionEvent(
                    UUID.randomUUID().toString(),
                    "User" + i,
                    "Test" + i,
                    OffsetDateTime.now()
            );

            mockConsumer.addRecord(new ConsumerRecord<>(
                    TOPIC, 0, (long) i,
                    "User" + i + "-Test" + i,
                    event
            ));
        }

        // When - Utilise la vraie méthode poll
        List<ConnectionEvent> events = consumer.poll(Duration.ofMillis(100));

        // Then
        assertThat(events).hasSize(5);

        // Vérifie que chaque événement est correct
        for (int i = 0; i < 5; i++) {
            ConnectionEvent event = events.get(i);
            assertThat(event.firstName()).isEqualTo("User" + i);
            assertThat(event.lastName()).isEqualTo("Test" + i);
        }
    }

    @Test
    void shouldConsumeMessageWithAllFields() {
        // Given
        String id = UUID.randomUUID().toString();
        OffsetDateTime timestamp = OffsetDateTime.now();
        ConnectionEvent event = new ConnectionEvent(id, "Alice", "Smith", timestamp);

        mockConsumer.addRecord(new ConsumerRecord<>(
                TOPIC, 0, 0L,
                "Alice-Smith",
                event
        ));

        // When - Utilise la vraie méthode poll
        List<ConnectionEvent> events = consumer.poll(Duration.ofMillis(100));

        // Then
        assertThat(events).hasSize(1);
        ConnectionEvent consumedEvent = events.get(0);

        assertThat(consumedEvent.id()).isEqualTo(id);
        assertThat(consumedEvent.firstName()).isEqualTo("Alice");
        assertThat(consumedEvent.lastName()).isEqualTo("Smith");
        assertThat(consumedEvent.timestamp()).isEqualTo(timestamp);
    }

    @Test
    void shouldHandleEmptyPoll() {
        // When - Utilise la vraie méthode poll sans messages
        List<ConnectionEvent> events = consumer.poll(Duration.ofMillis(100));

        // Then
        assertThat(events).isEmpty();
    }

    @Test
    void shouldConsumeMessagesInOrder() {
        // Given
        var names = new String[]{"Alice", "Bob", "Charlie"};
        for (var i = 0; i < names.length; i++) {
            var event = new ConnectionEvent(
                    UUID.randomUUID().toString(),
                    names[i],
                    "Test",
                    OffsetDateTime.now()
            );

            mockConsumer.addRecord(new ConsumerRecord<>(
                    TOPIC, 0, (long) i,
                    names[i] + "-Test",
                    event
            ));
        }

        // When - Utilise la vraie méthode poll
        List<ConnectionEvent> events = consumer.poll(Duration.ofMillis(100));

        // Then
        assertThat(events).hasSize(3);

        List<String> consumedNames = events.stream()
                .map(ConnectionEvent::firstName)
                .toList();

        assertThat(consumedNames).containsExactly("Alice", "Bob", "Charlie");
    }
}
