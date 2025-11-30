package com.esgi.kafka.tp02.topology;

import com.esgi.kafka.tp02.model.LatencyStats;
import com.esgi.kafka.tp02.model.Metric;
import com.esgi.kafka.tp02.model.Visit;
import com.esgi.kafka.tp02.serde.JsonSerde;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.WindowStore;

import java.time.Duration;

/**
 * Classe principale pour construire la topologie Kafka Streams.
 * Cette classe contient des placeholders pour que les étudiants implémentent
 * les différentes parties de la topologie.
 */
public class StreamProcessing {

    // Noms des stores pour les Interactive Queries
    public static final String ALL_TIMES_VISITS_STORE = "AllTimesVisits";
    public static final String VISITS_PER_URL_PER_MINUTE_STORE = "VisitsPerUrlPerMinute";
    public static final String VISITS_PER_CATEGORY_BUCKETED_PER_MINUTE_STORE = "VisitsPerCategoryBucketedPerMinute";
    public static final String AVERAGE_LATENCY_PER_URL_BUCKETED_PER_MINUTE_STORE = "AverageLatencyPerUrlBucketedPerMinute";

    // Noms des topics
    private static final String VISITS_TOPIC = "visits";
    private static final String METRICS_TOPIC = "metrics";

    /**
     * Construit la topologie complète de traitement des streams.
     *
     * @return la topologie configurée
     */
    public Topology buildTopology() {
        var builder = new StreamsBuilder();

        // Création des Serdes
        var visitSerde = JsonSerde.jsonSerde(Visit.class);
        var metricSerde = JsonSerde.jsonSerde(Metric.class);
        var latencyStatsSerde = JsonSerde.jsonSerde(LatencyStats.class);

        // Lecture du stream de visites
        var visitsStream = builder.stream(
                VISITS_TOPIC,
                Consumed.with(Serdes.String(), visitSerde)
        );

        // Lecture du stream de métriques
        var metricsStream = builder.stream(
                METRICS_TOPIC,
                Consumed.with(Serdes.String(), metricSerde)
        );

        // Partie 1: Statistiques de base
        buildAllTimesVisitsStore(visitsStream);
        buildVisitsPerUrlPerMinuteStore(visitsStream);

        // Partie 2: Statistiques avancées
        buildVisitsPerCategoryPerMinuteStore(visitsStream);
        buildAverageLatencyPerUrlPerMinuteStore(visitsStream, metricsStream, latencyStatsSerde);

        return builder.build();
    }

    /**
     * Crée le store AllTimesVisits qui compte le nombre total de visites par URL
     * depuis le début du stream.
     *
     * TODO: Implémenter cette méthode
     * Indices:
     * - Matérialiser avec le nom ALL_TIMES_VISITS_STORE
     *
     * @param visitsStream le stream de visites
     */
    private void buildAllTimesVisitsStore(KStream<String, Visit> visitsStream) {
        // TODO: À IMPLEMENTER PAR L'ÉTUDIANT

    }

    /**
     * Crée le store VisitsPerUrlPerMinute qui compte le nombre de visites par URL
     * par fenêtre d'une minute.
     *
     * TODO: Implémenter cette méthode
     * Indices:
     * - Utiliser windowedBy
     * - Matérialiser avec le nom VISITS_PER_URL_PER_MINUTE_STORE
     *
     * @param visitsStream le stream de visites
     */
    private void buildVisitsPerUrlPerMinuteStore(KStream<String, Visit> visitsStream) {
        // TODO: À IMPLEMENTER PAR L'ÉTUDIANT

    }

    /**
     * Crée le store VisitsPerCategoryBucketedPerMinute qui compte le nombre de visites
     * par catégorie par fenêtre d'une minute.
     *
     * TODO: Implémenter cette méthode
     * Indices:
     * - Filtrer les visites qui ont une catégorie
     * - Utiliser windowedBy
     *
     * @param visitsStream le stream de visites
     */
    private void buildVisitsPerCategoryPerMinuteStore(KStream<String, Visit> visitsStream) {
        // TODO: À IMPLEMENTER PAR L'ÉTUDIANT

    }

    /**
     * Crée le store AverageLatencyPerUrlBucketedPerMinute qui calcule la latence moyenne
     * par URL par fenêtre d'une minute.
     *
     * TODO: Implémenter cette méthode
     * Indices:
     * - Faire un join entre visitsStream et metricsStream (utiliser join avec une fenêtre de 1 minute)
     * - Créer un objet qui combine Visit et Metric
     * - Matérialiser avec le nom AVERAGE_LATENCY_PER_URL_BUCKETED_PER_MINUTE_STORE
     *
     * @param visitsStream le stream de visites
     * @param metricsStream le stream de métriques
     * @param latencyStatsSerde le serde pour LatencyStats
     */
    private void buildAverageLatencyPerUrlPerMinuteStore(
            KStream<String, Visit> visitsStream,
            KStream<String, Metric> metricsStream,
            Serde<LatencyStats> latencyStatsSerde
    ) {
        // TODO: À IMPLEMENTER PAR L'ÉTUDIANT

    }
}
