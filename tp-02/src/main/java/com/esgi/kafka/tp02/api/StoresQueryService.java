package com.esgi.kafka.tp02.api;

import com.esgi.kafka.tp02.model.LatencyStats;
import com.esgi.kafka.tp02.topology.StreamProcessing;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.*;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * Service pour interroger les stores Kafka Streams via Interactive Queries.
 * Cette classe fournit des méthodes pour accéder aux différentes statistiques
 * calculées par la topologie Kafka Streams.
 */
@Slf4j
@RequiredArgsConstructor
public class StoresQueryService {

    private final KafkaStreams kafkaStreams;

    /**
     * Récupère le nombre total de visites pour une URL donnée depuis le début du stream.
     * <p>
     * TODO: Implémenter cette méthode
     * Indices:
     * - Utiliser kafkaStreams.store() avec StoreQueryParameters
     * - Le store est de type ReadOnlyKeyValueStore<String, Long>
     *
     * @param url l'URL pour laquelle récupérer les statistiques
     * @return le nombre de visites, ou null si aucune donnée
     */
    public Long getAllTimesVisitsForUrl(String url) {
        // TODO: À IMPLEMENTER PAR L'ÉTUDIANT
        return 0L;
    }

    /**
     * Récupère toutes les visites totales par URL.
     * TODO: Implémenter cette méthode
     *
     * @return une map URL -> nombre de visites
     */
    public Map<String, Long> getAllTimesVisits() {
        // TODO: À IMPLEMENTER PAR L'ÉTUDIANT
        return new HashMap<>();
    }

    /**
     * Récupère le nombre de visites par URL pour une fenêtre temporelle donnée.
     * <p>
     * TODO: Implémenter cette méthode
     * Indices:
     * - Utiliser kafkaStreams.store() avec StoreQueryParameters
     * - Le store est de type ReadOnlyWindowStore<String, Long>
     * - Utiliser store.fetch(url, timeFrom, timeTo) pour récupérer les fenêtres
     * - Parcourir le WindowStoreIterator pour construire la map résultat
     *
     * @param url      l'URL pour laquelle récupérer les statistiques
     * @param timeFrom timestamp de début (en millisecondes depuis epoch)
     * @param timeTo   timestamp de fin (en millisecondes depuis epoch)
     * @return une map avec les fenêtres et le nombre de visites
     */
    public Map<Long, Long> getVisitsPerUrlPerMinute(String url, long timeFrom, long timeTo) {
        // TODO: À IMPLEMENTER PAR L'ÉTUDIANT
        return new HashMap<>();
    }

    /**
     * Récupère le nombre de visites par catégorie pour une fenêtre temporelle donnée.
     * <p>
     * TODO: Implémenter cette méthode
     * Indices:
     * - Utiliser kafkaStreams.store() avec StoreQueryParameters
     * - Le store est de type ReadOnlyWindowStore<String, Long>
     * - Utiliser store.fetch(category, timeFrom, timeTo) pour récupérer les fenêtres
     *
     * @param category la catégorie pour laquelle récupérer les statistiques
     * @param timeFrom timestamp de début (en millisecondes depuis epoch)
     * @param timeTo   timestamp de fin (en millisecondes depuis epoch)
     * @return une map avec les fenêtres et le nombre de visites
     */
    public Map<Long, Long> getVisitsPerCategoryPerMinute(String category, long timeFrom, long timeTo) {
        // TODO: À IMPLEMENTER PAR L'ÉTUDIANT
        return new HashMap<>();
    }

    /**
     * Récupère la latence moyenne par URL pour une fenêtre temporelle donnée.
     * <p>
     * TODO: Implémenter cette méthode
     * Indices:
     * - Utiliser kafkaStreams.store() avec StoreQueryParameters
     * - Le store est de type ReadOnlyWindowStore<String, LatencyStats>
     * - Utiliser store.fetch(url, timeFrom, timeTo) pour récupérer les fenêtres
     * - Calculer la moyenne avec latencyStats.getAverageLatency()
     *
     * @param url      l'URL pour laquelle récupérer les statistiques
     * @param timeFrom timestamp de début (en millisecondes depuis epoch)
     * @param timeTo   timestamp de fin (en millisecondes depuis epoch)
     * @return une map avec les fenêtres et la latence moyenne
     */
    public Map<Long, Double> getAverageLatencyPerUrlPerMinute(String url, long timeFrom, long timeTo) {
        // TODO: À IMPLEMENTER PAR L'ÉTUDIANT
        return new HashMap<>();
    }

    /**
     * Récupère toutes les catégories avec leurs statistiques pour une fenêtre temporelle.
     *
     * @param timeFrom timestamp de début (en millisecondes depuis epoch)
     * @param timeTo   timestamp de fin (en millisecondes depuis epoch)
     * @return une map catégorie -> map(fenêtre -> nombre de visites)
     */
    public Map<String, Map<Long, Long>> getAllCategoriesVisitsPerMinute(long timeFrom, long timeTo) {
        // TODO: À IMPLEMENTER PAR L'ÉTUDIANT
        return new HashMap<>();
    }
}
