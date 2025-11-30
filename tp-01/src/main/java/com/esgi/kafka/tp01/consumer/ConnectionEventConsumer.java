package com.esgi.kafka.tp01.consumer;

import com.esgi.kafka.model.ConnectionEvent;
import com.esgi.kafka.serde.JsonDeserializer;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

/**
 * Consumer Kafka pour les événements de connexion.
 * Consomme des messages depuis le topic "connection-events".
 */
@Slf4j
public class ConnectionEventConsumer implements AutoCloseable {

    private static final String TOPIC_NAME = "connection-events";
    private final Consumer<String, ConnectionEvent> consumer;

    /**
     * Constructeur avec injection de Consumer (pour les tests)
     * Accepte aussi bien KafkaConsumer que MockConsumer
     */
    public ConnectionEventConsumer(Consumer<String, ConnectionEvent> consumer) {
        this.consumer = consumer;
    }

    /**
     * Constructeur avec configuration personnalisée
     */
    public ConnectionEventConsumer(Properties config) {
        this.consumer = new KafkaConsumer<>(
                config,
                new StringDeserializer(),
                new JsonDeserializer<>(ConnectionEvent.class)
        );
        this.consumer.subscribe(Collections.singletonList(TOPIC_NAME));
    }

    /**
     * Constructeur par défaut avec configuration standard
     */
    public ConnectionEventConsumer(String bootstrapServers, String groupId) {
        this(createDefaultConfig(bootstrapServers, groupId));
    }

    /**
     * Poll les messages pendant une durée donnée et retourne tous les événements reçus
     * <p>
     * TODO: Implémenter cette méthode
     *
     * @param timeout Durée maximale d'attente
     * @return Liste des événements consommés
     */
    public List<ConnectionEvent> poll(Duration timeout) {
        // TODO: À IMPLEMENTER PAR L'ÉTUDIANT

    }

    /**
     * Crée une configuration par défaut pour le consumer
     */
    private static Properties createDefaultConfig(String bootstrapServers, String groupId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, "connection-event-consumer");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "1000");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "100");
        return props;
    }

    @Override
    public void close() {
        log.info("Fermeture du consumer");
        consumer.close();
    }
}
