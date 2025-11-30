package com.esgi.kafka.tp01.producer;

import com.esgi.kafka.model.ConnectionEvent;
import com.esgi.kafka.serde.JsonSerializer;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.OffsetDateTime;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Future;

/**
 * Producer Kafka pour les événements de connexion.
 * Produit des messages dans le topic "connection-events" avec:
 * - Clé: "firstName-lastName"
 * - Valeur: ConnectionEvent sérialisé en JSON
 */
@Slf4j
public class ConnectionEventProducer implements AutoCloseable {

    private static final String TOPIC_NAME = "connection-events";
    private final Producer<String, ConnectionEvent> producer;

    /**
     * Constructeur avec injection de Producer (pour les tests)
     * Accepte aussi bien KafkaProducer que MockProducer
     */
    public ConnectionEventProducer(Producer<String, ConnectionEvent> producer) {
        this.producer = producer;
    }

    /**
     * Constructeur avec configuration personnalisée
     */
    public ConnectionEventProducer(Properties config) {
        this(new KafkaProducer<>(
                config,
                new StringSerializer(),
                new JsonSerializer<>()
        ));
    }

    /**
     * Constructeur par défaut avec configuration standard
     */
    public ConnectionEventProducer(String bootstrapServers) {
        this(createDefaultConfig(bootstrapServers));
    }

    /**
     * Produit un événement de connexion dans Kafka
     * <p>
     * TODO: Implémenter cette méthode
     * @param firstName Prénom de l'utilisateur
     * @param lastName  Nom de famille de l'utilisateur
     * @return Future contenant les métadonnées du message produit
     */
    public Future<RecordMetadata> produce(String firstName, String lastName) {
        // TODO: À IMPLEMENTER PAR L'ÉTUDIANT
        var event = _;

        return produce(firstName, lastName, event);
    }

    /**
     * Produit un événement de connexion personnalisé dans Kafka
     * <p>
     * TODO: Implémenter cette méthode
     * @param firstName Prénom (utilisé pour la clé)
     * @param lastName  Nom (utilisé pour la clé)
     * @param event     L'événement à produire
     * @return Future contenant les métadonnées du message produit
     */
    public Future<RecordMetadata> produce(String firstName, String lastName, ConnectionEvent event) {
        // TODO: À IMPLEMENTER PAR L'ÉTUDIANT

    }

    /**
     * Formate la clé du message Kafka
     */
    private String formatKey(String firstName, String lastName) {
        return firstName + "-" + lastName;
    }

    /**
     * Crée une configuration par défaut pour le producer
     */
    private static Properties createDefaultConfig(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "connection-event-producer");
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        return props;
    }

    /**
     * Flush tous les messages en attente
     */
    public void flush() {
        producer.flush();
    }

    @Override
    public void close() {
        log.info("Fermeture du producer");
        producer.close();
    }
}
