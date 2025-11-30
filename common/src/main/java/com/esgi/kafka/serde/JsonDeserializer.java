package com.esgi.kafka.serde;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;

import java.util.Map;

/**
 * Désérialiseur JSON générique pour Kafka.
 * Utilise Jackson pour convertir du JSON en objets Java.
 *
 * @param <T> Le type d'objet à désérialiser
 */
@Slf4j
public class JsonDeserializer<T> implements Deserializer<T> {

    private final ObjectMapper objectMapper;
    private final Class<T> targetType;

    public JsonDeserializer(Class<T> targetType) {
        this.targetType = targetType;
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
    }

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        // Configuration optionnelle
    }

    @Override
    public T deserialize(String topic, byte[] data) {
        if (data == null) {
            return null;
        }

        try {
            return objectMapper.readValue(data, targetType);
        } catch (Exception e) {
            log.error("Erreur lors de la désérialisation de l'objet pour le topic {}", topic, e);
            throw new SerializationException("Erreur lors de la désérialisation JSON", e);
        }
    }

    @Override
    public void close() {
        // Rien à fermer
    }
}
