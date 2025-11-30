package com.esgi.kafka.tp02.serde;

import com.esgi.kafka.serde.JsonDeserializer;
import com.esgi.kafka.serde.JsonSerializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;

/**
 * Utilitaire pour créer des Serdes JSON pour Kafka Streams.
 */
public class JsonSerde {

    /**
     * Crée un Serde JSON pour le type spécifié
     *
     * @param targetType le type de classe à sérialiser/désérialiser
     * @param <T> le type générique
     * @return un Serde configuré pour JSON
     */
    public static <T> Serde<T> jsonSerde(Class<T> targetType) {
        return Serdes.serdeFrom(
                new JsonSerializer<>(),
                new JsonDeserializer<>(targetType)
        );
    }
}
