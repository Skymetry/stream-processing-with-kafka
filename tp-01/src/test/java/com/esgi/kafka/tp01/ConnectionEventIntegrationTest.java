package com.esgi.kafka.tp01;

import com.esgi.kafka.model.ConnectionEvent;
import com.esgi.kafka.serde.JsonSerializer;
import com.esgi.kafka.tp01.consumer.ConnectionEventConsumer;
import com.esgi.kafka.tp01.producer.ConnectionEventProducer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests d'intégration validant le scénario complet de l'énoncé TP-01:
 * - Production de ConnectionEvent dans le topic "connection-events"
 * - Clé au format "firstName-lastName"
 * - Valeur sérialisée en JSON
 * - Consommation et désérialisation correcte
 *
 * Utilise les vraies classes ConnectionEventProducer et ConnectionEventConsumer
 * avec injection de MockProducer et MockConsumer
 */
@DisplayName("TP-01 - Tests d'intégration Producer & Consumer")
class ConnectionEventIntegrationTest {

    private static final String TOPIC = "connection-events";
    private static final TopicPartition PARTITION_0 = new TopicPartition(TOPIC, 0);

    private MockProducer<String, ConnectionEvent> mockProducer;
    private MockConsumer<String, ConnectionEvent> mockConsumer;

    private ConnectionEventProducer producer;
    private ConnectionEventConsumer consumer;

    @BeforeEach
    void setUp() {
        // Setup Mock Producer
        mockProducer = new MockProducer<>(
                true,
                new StringSerializer(),
                new JsonSerializer<>()
        );

        // Setup Mock Consumer
        mockConsumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mockConsumer.assign(Collections.singletonList(PARTITION_0));
        HashMap<TopicPartition, Long> beginningOffsets = new HashMap<>();
        beginningOffsets.put(PARTITION_0, 0L);
        mockConsumer.updateBeginningOffsets(beginningOffsets);

        // Injection des mocks dans les vraies classes
        producer = new ConnectionEventProducer(mockProducer);
        consumer = new ConnectionEventConsumer(mockConsumer);
    }

    @Test
    @DisplayName("Doit produire et consommer un événement de connexion avec le bon format de clé")
    void shouldProduceAndConsumeConnectionEventWithCorrectKeyFormat() throws Exception {
        // Given - Création d'un événement de connexion
        var firstName = "John";
        var lastName = "Doe";
        var expectedKey = firstName + "-" + lastName;

        var event = new ConnectionEvent(
                UUID.randomUUID().toString(),
                firstName,
                lastName,
                OffsetDateTime.now()
        );

        // When - Production avec le vrai producer
        producer.produce(firstName, lastName, event).get();

        // Then - Vérification que le producer a bien envoyé le message
        List<ProducerRecord<String, ConnectionEvent>> producedRecords = mockProducer.history();
        assertThat(producedRecords)
                .hasSize(1)
                .first()
                .satisfies(record -> {
                    assertThat(record.topic()).isEqualTo(TOPIC);
                    assertThat(record.key()).isEqualTo(expectedKey);
                    assertThat(record.value()).isEqualTo(event);
                });

        // Simulation: transfert du message du producer au consumer
        ProducerRecord<String, ConnectionEvent> producedRecord = producedRecords.get(0);
        mockConsumer.addRecord(new ConsumerRecord<>(
                TOPIC, 0, 0L,
                producedRecord.key(),
                producedRecord.value()
        ));

        // When - Consommation avec le vrai consumer
        List<ConnectionEvent> consumedEvents = consumer.poll(Duration.ofMillis(100));

        // Then - Vérification de la consommation
        assertThat(consumedEvents).hasSize(1);
        ConnectionEvent consumedEvent = consumedEvents.get(0);
        assertThat(consumedEvent)
                .isNotNull()
                .satisfies(e -> {
                    assertThat(e.id()).isEqualTo(event.id());
                    assertThat(e.firstName()).isEqualTo(firstName);
                    assertThat(e.lastName()).isEqualTo(lastName);
                    assertThat(e.timestamp()).isEqualTo(event.timestamp());
                });
    }

    @Test
    @DisplayName("Doit valider que tous les champs obligatoires sont présents")
    void shouldValidateAllMandatoryFieldsArePresent() throws Exception {
        // Given
        String id = UUID.randomUUID().toString();
        OffsetDateTime timestamp = OffsetDateTime.now();

        ConnectionEvent event = new ConnectionEvent(id, "Alice", "Smith", timestamp);

        // When - Production avec le vrai producer
        producer.produce("Alice", "Smith", event).get();

        // Transfert au consumer
        ProducerRecord<String, ConnectionEvent> producedRecord = mockProducer.history().get(0);
        mockConsumer.addRecord(new ConsumerRecord<>(
                TOPIC, 0, 0L,
                producedRecord.key(),
                producedRecord.value()
        ));

        // When - Consommation avec le vrai consumer
        List<ConnectionEvent> events = consumer.poll(Duration.ofMillis(100));

        // Then
        assertThat(events).hasSize(1);
        ConnectionEvent consumedEvent = events.get(0);

        assertThat(consumedEvent.id())
                .as("L'UUID doit être présent")
                .isNotNull()
                .isEqualTo(id);

        assertThat(consumedEvent.firstName())
                .as("Le prénom doit être présent")
                .isNotNull()
                .isEqualTo("Alice");

        assertThat(consumedEvent.lastName())
                .as("Le nom doit être présent")
                .isNotNull()
                .isEqualTo("Smith");

        assertThat(consumedEvent.timestamp())
                .as("Le timestamp doit être présent")
                .isNotNull()
                .isEqualTo(timestamp);
    }

    @Test
    @DisplayName("Doit valider que l'UUID est unique pour chaque événement")
    void shouldValidateUuidIsUniqueForEachEvent() throws Exception {
        // Given & When - Production avec le vrai producer (génère automatiquement des UUIDs)
        for (int i = 0; i < 3; i++) {
            producer.produce("User", "Test").get();
        }

        // Then - Vérifie que chaque événement a un UUID unique
        var ids = mockProducer.history().stream()
                .map(record -> record.value().id())
                .toList();

        assertThat(ids)
                .hasSize(3)
                .doesNotHaveDuplicates();
    }
}
