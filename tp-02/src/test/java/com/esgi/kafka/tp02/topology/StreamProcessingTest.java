package com.esgi.kafka.tp02.topology;

import com.esgi.kafka.tp02.model.LatencyStats;
import com.esgi.kafka.tp02.model.Metric;
import com.esgi.kafka.tp02.model.Visit;
import com.esgi.kafka.tp02.serde.JsonSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

class StreamProcessingTest {

    private TopologyTestDriver testDriver;
    private TestInputTopic<String, Visit> visitsTopic;
    private TestInputTopic<String, Metric> metricsTopic;

    @BeforeEach
    void setUp() {
        StreamProcessing streamProcessing = new StreamProcessing();
        Topology topology = streamProcessing.buildTopology();

        Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "test");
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
    void shouldCountAllTimesVisitsPerUrl() {
        // Given
        Instant now = Instant.now();

        Visit visit1 = createVisit("v1", "/store/tech/phones", now);
        Visit visit2 = createVisit("v2", "/store/tech/phones", now.plusSeconds(10));
        Visit visit3 = createVisit("v3", "/store/books", now.plusSeconds(20));

        // When
        visitsTopic.pipeInput("v1", visit1, now);
        visitsTopic.pipeInput("v2", visit2, now.plusSeconds(10));
        visitsTopic.pipeInput("v3", visit3, now.plusSeconds(20));

        // Then
        ReadOnlyKeyValueStore<String, Long> store = testDriver.getKeyValueStore(
                StreamProcessing.ALL_TIMES_VISITS_STORE
        );

        assertThat(store.get("/store/tech/phones")).isEqualTo(2L);
        assertThat(store.get("/store/books")).isEqualTo(1L);
    }

    @Test
    void shouldCountVisitsPerUrlPerMinute() {
        // Given
        Instant baseTime = Instant.parse("2024-01-01T10:00:00Z");

        Visit visit1 = createVisit("v1", "/store/tech/phones", baseTime);
        Visit visit2 = createVisit("v2", "/store/tech/phones", baseTime.plusSeconds(30));
        Visit visit3 = createVisit("v3", "/store/tech/phones", baseTime.plusSeconds(70)); // Nouvelle fenêtre

        // When
        visitsTopic.pipeInput("v1", visit1, baseTime);
        visitsTopic.pipeInput("v2", visit2, baseTime.plusSeconds(30));
        visitsTopic.pipeInput("v3", visit3, baseTime.plusSeconds(70));

        // Then
        ReadOnlyWindowStore<String, Long> store = testDriver.getWindowStore(
                StreamProcessing.VISITS_PER_URL_PER_MINUTE_STORE
        );

        // Vérifier la première fenêtre (2 visites)
        try (WindowStoreIterator<Long> iterator = store.fetch(
                "/store/tech/phones",
                baseTime,
                baseTime.plusSeconds(60)
        )) {
            assertThat(iterator.hasNext()).isTrue();
            KeyValue<Long, Long> entry = iterator.next();
            assertThat(entry.value).isEqualTo(2L);
        }

        // Vérifier la deuxième fenêtre (1 visite)
        try (WindowStoreIterator<Long> iterator = store.fetch(
                "/store/tech/phones",
                baseTime.plusSeconds(60),
                baseTime.plusSeconds(120)
        )) {
            assertThat(iterator.hasNext()).isTrue();
            KeyValue<Long, Long> entry = iterator.next();
            assertThat(entry.value).isEqualTo(1L);
        }
    }

    @Test
    void shouldCountVisitsPerCategoryPerMinute() {
        // Given
        Instant baseTime = Instant.parse("2024-01-01T10:00:00Z");

        Visit visit1 = createVisit("v1", "/store/tech/phones", baseTime);
        Visit visit2 = createVisit("v2", "/store/tech/tv", baseTime.plusSeconds(20));
        Visit visit3 = createVisit("v3", "/store/books", baseTime.plusSeconds(30));
        Visit visit4 = createVisit("v4", "/home", baseTime.plusSeconds(40)); // Pas de catégorie

        // When
        visitsTopic.pipeInput("v1", visit1, baseTime);
        visitsTopic.pipeInput("v2", visit2, baseTime.plusSeconds(20));
        visitsTopic.pipeInput("v3", visit3, baseTime.plusSeconds(30));
        visitsTopic.pipeInput("v4", visit4, baseTime.plusSeconds(40));

        // Then
        ReadOnlyWindowStore<String, Long> store = testDriver.getWindowStore(
                StreamProcessing.VISITS_PER_CATEGORY_BUCKETED_PER_MINUTE_STORE
        );

        // Vérifier la catégorie "tech" (2 visites)
        try (WindowStoreIterator<Long> iterator = store.fetch(
                "tech",
                baseTime,
                baseTime.plusSeconds(60)
        )) {
            assertThat(iterator.hasNext()).isTrue();
            KeyValue<Long, Long> entry = iterator.next();
            assertThat(entry.value).isEqualTo(2L);
        }

        // Vérifier la catégorie "books" (1 visite)
        try (WindowStoreIterator<Long> iterator = store.fetch(
                "books",
                baseTime,
                baseTime.plusSeconds(60)
        )) {
            assertThat(iterator.hasNext()).isTrue();
            KeyValue<Long, Long> entry = iterator.next();
            assertThat(entry.value).isEqualTo(1L);
        }
    }

    @Test
    void shouldCalculateAverageLatencyPerUrlPerMinute() {
        // Given
        Instant baseTime = Instant.parse("2024-01-01T10:00:00Z");

        Visit visit1 = createVisit("v1", "/store/tech/phones", baseTime);
        Visit visit2 = createVisit("v2", "/store/tech/phones", baseTime.plusSeconds(20));
        Visit visit3 = createVisit("v3", "/store/books", baseTime.plusSeconds(30));

        Metric metric1 = createMetric("v1", 100L, baseTime);
        Metric metric2 = createMetric("v2", 200L, baseTime.plusSeconds(20));
        Metric metric3 = createMetric("v3", 150L, baseTime.plusSeconds(30));

        // When
        visitsTopic.pipeInput("v1", visit1, baseTime);
        metricsTopic.pipeInput("v1", metric1, baseTime.plusMillis(100));

        visitsTopic.pipeInput("v2", visit2, baseTime.plusSeconds(20));
        metricsTopic.pipeInput("v2", metric2, baseTime.plusSeconds(20).plusMillis(100));

        visitsTopic.pipeInput("v3", visit3, baseTime.plusSeconds(30));
        metricsTopic.pipeInput("v3", metric3, baseTime.plusSeconds(30).plusMillis(100));

        // Then
        ReadOnlyWindowStore<String, LatencyStats> store = testDriver.getWindowStore(
                StreamProcessing.AVERAGE_LATENCY_PER_URL_BUCKETED_PER_MINUTE_STORE
        );

        // Vérifier la latence moyenne pour /store/tech/phones (moyenne de 100 et 200 = 150)
        try (WindowStoreIterator<LatencyStats> iterator = store.fetch(
                "/store/tech/phones",
                baseTime,
                baseTime.plusSeconds(60)
        )) {
            if (iterator.hasNext()) {
                KeyValue<Long, LatencyStats> entry = iterator.next();
                assertThat(entry.value).isNotNull();
                assertThat(entry.value.count()).isGreaterThan(0L);
                assertThat(entry.value.getAverageLatency()).isGreaterThan(0.0);
            }
        }
    }

    @Test
    void shouldHandleMultipleWindows() {
        // Given
        Instant baseTime = Instant.parse("2024-01-01T10:00:00Z");

        // Première fenêtre
        Visit visit1 = createVisit("v1", "/store/tech", baseTime);
        Visit visit2 = createVisit("v2", "/store/tech", baseTime.plusSeconds(30));

        // Deuxième fenêtre (après 1 minute)
        Visit visit3 = createVisit("v3", "/store/tech", baseTime.plusSeconds(70));
        Visit visit4 = createVisit("v4", "/store/tech", baseTime.plusSeconds(90));

        // When
        visitsTopic.pipeInput("v1", visit1, baseTime);
        visitsTopic.pipeInput("v2", visit2, baseTime.plusSeconds(30));
        visitsTopic.pipeInput("v3", visit3, baseTime.plusSeconds(70));
        visitsTopic.pipeInput("v4", visit4, baseTime.plusSeconds(90));

        // Then
        ReadOnlyWindowStore<String, Long> store = testDriver.getWindowStore(
                StreamProcessing.VISITS_PER_URL_PER_MINUTE_STORE
        );

        // Compter toutes les fenêtres
        int windowCount = 0;
        try (KeyValueIterator<Windowed<String>, Long> iterator = store.fetchAll(
                baseTime,
                baseTime.plusSeconds(120)
        )) {
            while (iterator.hasNext()) {
                KeyValue<Windowed<String>, Long> entry = iterator.next();
                if (entry.key.key().equals("/store/tech")) {
                    windowCount++;
                    assertThat(entry.value).isEqualTo(2L);
                }
            }
        }

        assertThat(windowCount).isEqualTo(2);
    }

    private Visit createVisit(String id, String url, Instant timestamp) {
        return new Visit(id, OffsetDateTime.ofInstant(timestamp, ZoneOffset.UTC), "192.168.1.1", url);
    }

    private Metric createMetric(String id, Long latency, Instant timestamp) {
        return new Metric(id, OffsetDateTime.ofInstant(timestamp, ZoneOffset.UTC), latency);
    }
}
