package com.esgi.kafka.tp01.producer;

import com.esgi.kafka.model.ConnectionEvent;
import com.esgi.kafka.serde.JsonSerializer;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests unitaires pour ConnectionEventProducer
 * Teste la classe réelle avec injection de MockProducer
 */
class ConnectionEventProducerTest {

    private MockProducer<String, ConnectionEvent> mockProducer;
    private ConnectionEventProducer producer;

    @BeforeEach
    void setUp() {
        mockProducer = new MockProducer<>(
                true, // auto-complete
                new StringSerializer(),
                new JsonSerializer<>()
        );
        // Injection du MockProducer dans ConnectionEventProducer
        producer = new ConnectionEventProducer(mockProducer);
    }

    @Test
    void shouldProduceMessageWithCorrectKey() throws ExecutionException, InterruptedException {
        // Given
        var firstName = "John";
        var lastName = "Doe";
        var event = new ConnectionEvent(
                UUID.randomUUID().toString(),
                firstName,
                lastName,
                OffsetDateTime.now()
        );

        // When - Utilise la vraie méthode produce de ConnectionEventProducer
        producer.produce(firstName, lastName, event).get();

        // Then - Vérifie que le message a bien été envoyé au MockProducer
        var sentRecords = mockProducer.history();
        assertThat(sentRecords).hasSize(1);

        var sentRecord = sentRecords.get(0);
        assertThat(sentRecord.topic()).isEqualTo("connection-events");
        assertThat(sentRecord.key()).isEqualTo("John-Doe");
        assertThat(sentRecord.value()).isNotNull();
        assertThat(sentRecord.value().firstName()).isEqualTo("John");
        assertThat(sentRecord.value().lastName()).isEqualTo("Doe");
        assertThat(sentRecord.value().id()).isEqualTo(event.id());
    }

    @Test
    void shouldProduceMultipleMessages() throws ExecutionException, InterruptedException {
        // When - Utilise la vraie méthode produce
        for (var i = 0; i < 5; i++) {
            producer.produce("User" + i, "Test" + i).get();
        }

        // Then
        assertThat(mockProducer.history()).hasSize(5);

        // Vérifie que chaque message a la bonne clé
        for (var i = 0; i < 5; i++) {
            var record = mockProducer.history().get(i);
            assertThat(record.key()).isEqualTo("User" + i + "-Test" + i);
            assertThat(record.value().firstName()).isEqualTo("User" + i);
            assertThat(record.value().lastName()).isEqualTo("Test" + i);
        }
    }

    @Test
    void shouldProduceMessageWithAllFields() throws ExecutionException, InterruptedException {
        // Given
        var id = UUID.randomUUID().toString();
        var timestamp = OffsetDateTime.now();
        var event = new ConnectionEvent(
                id,
                "Alice",
                "Smith",
                timestamp
        );

        // When - Utilise la vraie méthode produce avec un événement personnalisé
        producer.produce("Alice", "Smith", event).get();

        // Then
        var sentRecord = mockProducer.history().get(0);
        var sentEvent = sentRecord.value();

        assertThat(sentEvent.id()).isEqualTo(id);
        assertThat(sentEvent.firstName()).isEqualTo("Alice");
        assertThat(sentEvent.lastName()).isEqualTo("Smith");
        assertThat(sentEvent.timestamp()).isEqualTo(timestamp);
    }

    @Test
    void shouldFormatKeyCorrectly() throws ExecutionException, InterruptedException {
        // Given
        var testCases = new String[][]{
                {"John", "Doe", "John-Doe"},
                {"Alice", "Smith", "Alice-Smith"},
                {"Bob", "Johnson", "Bob-Johnson"}
        };

        // When & Then
        for (var testCase : testCases) {
            var firstName = testCase[0];
            var lastName = testCase[1];
            var expectedKey = testCase[2];

            // Utilise la vraie méthode produce
            producer.produce(firstName, lastName).get();

            var history = mockProducer.history();
            var sentRecord = history.get(history.size() - 1);
            assertThat(sentRecord.key()).isEqualTo(expectedKey);
        }
    }

    @Test
    void shouldGenerateUniqueIdsWhenCalledMultipleTimes() throws ExecutionException, InterruptedException {
        // When - Appelle produce plusieurs fois avec les mêmes noms
        producer.produce("John", "Doe").get();
        producer.produce("John", "Doe").get();
        producer.produce("John", "Doe").get();

        // Then - Vérifie que chaque événement a un ID unique
        var ids = mockProducer.history().stream()
                .map(record -> record.value().id())
                .toList();

        assertThat(ids)
                .hasSize(3)
                .doesNotHaveDuplicates();
    }

    @Test
    void shouldFlushMessagesCorrectly() throws ExecutionException, InterruptedException {
        // Given
        producer.produce("John", "Doe");
        producer.produce("Alice", "Smith");

        // When
        producer.flush();

        // Then - Vérifie que flush a été appelé sur le producer
        assertThat(mockProducer.history()).hasSize(2);
        assertThat(mockProducer.completeNext()).isFalse(); // Pas de messages en attente
    }
}
