package com.esgi.kafka.tp02;

import com.esgi.kafka.tp02.model.LatencyStats;
import com.esgi.kafka.tp02.model.Metric;
import com.esgi.kafka.tp02.model.Visit;
import com.esgi.kafka.tp02.serde.JsonSerde;
import com.esgi.kafka.tp02.topology.StreamProcessing;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests d'intégration pour valider le scénario complet de traitement des visites.
 */
class VisitStreamIntegrationTest {

    private TopologyTestDriver testDriver;
    private TestInputTopic<String, Visit> visitsTopic;
    private TestInputTopic<String, Metric> metricsTopic;

    @BeforeEach
    void setUp() {
        StreamProcessing streamProcessing = new StreamProcessing();
        Topology topology = streamProcessing.buildTopology();

        Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "integration-test");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:1234");
        config.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        config.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        testDriver = new TopologyTestDriver(topology, config);

        visitsTopic = testDriver.createInputTopic(
                "visits",
                Serdes.String().serializer(),
                JsonSerde.jsonSerde(Visit.class).serializer()
        );

        metricsTopic = testDriver.createInputTopic(
                "metrics",
                Serdes.String().serializer(),
                JsonSerde.jsonSerde(Metric.class).serializer()
        );
    }

    @AfterEach
    void tearDown() {
        if (testDriver != null) {
            testDriver.close();
        }
    }

    @Test
    void shouldProcessCompleteECommerceScenario() {
        // Given - Simuler une heure de trafic e-commerce
        Instant baseTime = Instant.parse("2024-01-01T14:00:00Z");

        // Scénario: Un utilisateur parcourt le site
        List<Visit> visits = new ArrayList<>();
        List<Metric> metrics = new ArrayList<>();

        // Visite 1: Page d'accueil
        visits.add(createVisit("v1", "/home", baseTime));
        metrics.add(createMetric("v1", 50L, baseTime));

        // Visite 2-4: Navigation dans la catégorie tech (même minute)
        visits.add(createVisit("v2", "/store/tech", baseTime.plusSeconds(10)));
        metrics.add(createMetric("v2", 80L, baseTime.plusSeconds(10)));

        visits.add(createVisit("v3", "/store/tech/phones", baseTime.plusSeconds(20)));
        metrics.add(createMetric("v3", 120L, baseTime.plusSeconds(20)));

        visits.add(createVisit("v4", "/store/tech/tv", baseTime.plusSeconds(30)));
        metrics.add(createMetric("v4", 100L, baseTime.plusSeconds(30)));

        // Visite 5-6: Navigation dans la catégorie books (nouvelle minute)
        visits.add(createVisit("v5", "/store/books", baseTime.plusSeconds(70)));
        metrics.add(createMetric("v5", 60L, baseTime.plusSeconds(70)));

        visits.add(createVisit("v6", "/store/books/fiction", baseTime.plusSeconds(80)));
        metrics.add(createMetric("v6", 90L, baseTime.plusSeconds(80)));

        // When - Envoyer tous les événements
        for (int i = 0; i < visits.size(); i++) {
            Visit visit = visits.get(i);
            Metric metric = metrics.get(i);

            Instant visitTime = visit.timestamp().toInstant();
            visitsTopic.pipeInput(visit.id(), visit, visitTime);
            metricsTopic.pipeInput(metric.id(), metric, visitTime.plusMillis(10));
        }

        // Then - Vérifier les 4 stores

        // 1. AllTimesVisits - Total des visites par URL
        ReadOnlyKeyValueStore<String, Long> allTimesStore = testDriver.getKeyValueStore(
                StreamProcessing.ALL_TIMES_VISITS_STORE
        );

        assertThat(allTimesStore.get("/home")).isEqualTo(1L);
        assertThat(allTimesStore.get("/store/tech")).isEqualTo(1L);
        assertThat(allTimesStore.get("/store/tech/phones")).isEqualTo(1L);
        assertThat(allTimesStore.get("/store/tech/tv")).isEqualTo(1L);
        assertThat(allTimesStore.get("/store/books")).isEqualTo(1L);
        assertThat(allTimesStore.get("/store/books/fiction")).isEqualTo(1L);

        // 2. VisitsPerUrlPerMinute - Visites par URL par minute
        ReadOnlyWindowStore<String, Long> visitsPerUrlStore = testDriver.getWindowStore(
                StreamProcessing.VISITS_PER_URL_PER_MINUTE_STORE
        );

        // Vérifier /store/tech/phones dans la première minute
        try (WindowStoreIterator<Long> iterator = visitsPerUrlStore.fetch(
                "/store/tech/phones",
                baseTime,
                baseTime.plusSeconds(60)
        )) {
            assertThat(iterator.hasNext()).isTrue();
            assertThat(iterator.next().value).isEqualTo(1L);
        }

        // 3. VisitsPerCategoryBucketedPerMinute - Visites par catégorie par minute
        ReadOnlyWindowStore<String, Long> visitsPerCategoryStore = testDriver.getWindowStore(
                StreamProcessing.VISITS_PER_CATEGORY_BUCKETED_PER_MINUTE_STORE
        );

        // Compter les visites "tech" dans la première minute (3 URLs tech)
        long techVisitsInFirstMinute = 0;
        try (WindowStoreIterator<Long> iterator = visitsPerCategoryStore.fetch(
                "tech",
                baseTime,
                baseTime.plusSeconds(60)
        )) {
            if (iterator.hasNext()) {
                techVisitsInFirstMinute = iterator.next().value;
            }
        }
        assertThat(techVisitsInFirstMinute).isEqualTo(3L);

        // Compter les visites "books" dans la deuxième minute
        long booksVisitsInSecondMinute = 0;
        try (WindowStoreIterator<Long> iterator = visitsPerCategoryStore.fetch(
                "books",
                baseTime.plusSeconds(60),
                baseTime.plusSeconds(120)
        )) {
            if (iterator.hasNext()) {
                booksVisitsInSecondMinute = iterator.next().value;
            }
        }
        assertThat(booksVisitsInSecondMinute).isEqualTo(2L);

        // 4. AverageLatencyPerUrlBucketedPerMinute - Latence moyenne
        ReadOnlyWindowStore<String, LatencyStats> latencyStore = testDriver.getWindowStore(
                StreamProcessing.AVERAGE_LATENCY_PER_URL_BUCKETED_PER_MINUTE_STORE
        );

        // Vérifier qu'il y a des statistiques de latence
        long totalWindows = 0;
        try (KeyValueIterator<org.apache.kafka.streams.kstream.Windowed<String>, LatencyStats> iterator =
                     latencyStore.fetchAll(baseTime, baseTime.plusSeconds(120))) {
            while (iterator.hasNext()) {
                KeyValue<org.apache.kafka.streams.kstream.Windowed<String>, LatencyStats> entry = iterator.next();
                totalWindows++;
                assertThat(entry.value).isNotNull();
                assertThat(entry.value.count()).isGreaterThan(0L);
                assertThat(entry.value.getAverageLatency()).isGreaterThan(0.0);
            }
        }

        assertThat(totalWindows).isGreaterThan(0L);
    }

    @Test
    void shouldHandleHighVolumeTraffic() {
        // Given - Simuler un pic de trafic
        Instant baseTime = Instant.parse("2024-01-01T15:00:00Z");
        int numberOfVisits = 100;

        // When - Envoyer 100 visites sur différentes URLs
        for (int i = 0; i < numberOfVisits; i++) {
            String visitId = "v" + i;
            String url = "/store/tech/product" + (i % 10); // 10 produits différents
            Instant visitTime = baseTime.plusSeconds(i);

            Visit visit = createVisit(visitId, url, visitTime);
            Metric metric = createMetric(visitId, 100L + (i % 50), visitTime);

            visitsTopic.pipeInput(visitId, visit, visitTime);
            metricsTopic.pipeInput(visitId, metric, visitTime.plusMillis(10));
        }

        // Then - Vérifier que tous les événements sont traités
        ReadOnlyKeyValueStore<String, Long> allTimesStore = testDriver.getKeyValueStore(
                StreamProcessing.ALL_TIMES_VISITS_STORE
        );

        long totalVisits = 0;
        try (KeyValueIterator<String, Long> iterator = allTimesStore.all()) {
            while (iterator.hasNext()) {
                KeyValue<String, Long> entry = iterator.next();
                totalVisits += entry.value;
            }
        }

        assertThat(totalVisits).isEqualTo(numberOfVisits);
    }

    @Test
    void shouldCorrectlyHandleWindowBoundaries() {
        // Given - Événements exactement sur les limites de fenêtre
        Instant windowStart = Instant.parse("2024-01-01T16:00:00Z");
        Instant windowEnd = windowStart.plusSeconds(60);

        Visit visitAtStart = createVisit("v1", "/store/tech", windowStart);
        Visit visitAtEnd = createVisit("v2", "/store/tech", windowEnd.minusMillis(1));
        Visit visitAfterEnd = createVisit("v3", "/store/tech", windowEnd.plusMillis(1));

        // When
        visitsTopic.pipeInput("v1", visitAtStart, windowStart);
        visitsTopic.pipeInput("v2", visitAtEnd, windowEnd.minusMillis(1));
        visitsTopic.pipeInput("v3", visitAfterEnd, windowEnd.plusMillis(1));

        // Then
        ReadOnlyWindowStore<String, Long> store = testDriver.getWindowStore(
                StreamProcessing.VISITS_PER_URL_PER_MINUTE_STORE
        );

        // Les deux premières visites doivent être dans la même fenêtre
        try (WindowStoreIterator<Long> iterator = store.fetch(
                "/store/tech",
                windowStart,
                windowEnd
        )) {
            assertThat(iterator.hasNext()).isTrue();
            KeyValue<Long, Long> firstWindow = iterator.next();
            assertThat(firstWindow.value).isEqualTo(2L);

            // La troisième visite doit être dans une nouvelle fenêtre
            if (iterator.hasNext()) {
                KeyValue<Long, Long> secondWindow = iterator.next();
                assertThat(secondWindow.value).isEqualTo(1L);
            }
        }
    }

    private Visit createVisit(String id, String url, Instant timestamp) {
        return new Visit(
                id,
                OffsetDateTime.ofInstant(timestamp, ZoneOffset.UTC),
                "192.168.1.1",
                url
        );
    }

    private Metric createMetric(String id, Long latency, Instant timestamp) {
        return new Metric(
                id,
                OffsetDateTime.ofInstant(timestamp, ZoneOffset.UTC),
                latency
        );
    }
}
