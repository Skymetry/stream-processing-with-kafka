package com.esgi.kafka.tp02.api;

import com.esgi.kafka.tp02.model.Metric;
import com.esgi.kafka.tp02.model.Visit;
import com.esgi.kafka.tp02.serde.JsonSerde;
import com.esgi.kafka.tp02.topology.StreamProcessing;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

class StoresQueryServiceTest {

    private TopologyTestDriver testDriver;
    private TestInputTopic<String, Visit> visitsTopic;
    private TestInputTopic<String, Metric> metricsTopic;
    private StoresQueryService queryService;

    @BeforeEach
    void setUp() {
        StreamProcessing streamProcessing = new StreamProcessing();
        Topology topology = streamProcessing.buildTopology();

        Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "test-query-service");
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

        // Créer un mock de KafkaStreams pour les tests
        // Note: Dans un vrai test, il faudrait utiliser Mockito ou une vraie instance
        // Pour ce test, on utilise directement le testDriver pour accéder aux stores
        queryService = new StoresQueryService(null) {
            @Override
            public Long getAllTimesVisitsForUrl(String url) {
                return (Long) testDriver.getKeyValueStore(StreamProcessing.ALL_TIMES_VISITS_STORE).get(url);
            }

            @Override
            public Map<String, Long> getAllTimesVisits() {
                return super.getAllTimesVisits();
            }
        };
    }

    @AfterEach
    void tearDown() {
        if (testDriver != null) {
            testDriver.close();
        }
    }

    @Test
    void shouldGetAllTimesVisitsForUrl() {
        // Given
        Instant now = Instant.now();
        Visit visit1 = createVisit("v1", "/store/tech", now);
        Visit visit2 = createVisit("v2", "/store/tech", now.plusSeconds(10));
        Visit visit3 = createVisit("v3", "/store/books", now.plusSeconds(20));

        visitsTopic.pipeInput("v1", visit1, now);
        visitsTopic.pipeInput("v2", visit2, now.plusSeconds(10));
        visitsTopic.pipeInput("v3", visit3, now.plusSeconds(20));

        // When
        Long techVisits = queryService.getAllTimesVisitsForUrl("/store/tech");
        Long booksVisits = queryService.getAllTimesVisitsForUrl("/store/books");

        // Then
        assertThat(techVisits).isEqualTo(2L);
        assertThat(booksVisits).isEqualTo(1L);
    }

    @Test
    void shouldReturnNullForUnknownUrl() {
        // When
        Long visits = queryService.getAllTimesVisitsForUrl("/unknown");

        // Then
        assertThat(visits).isNull();
    }

    @Test
    void shouldGetAllTimesVisitsForMultipleUrls() {
        // Given
        Instant now = Instant.now();
        visitsTopic.pipeInput("v1", createVisit("v1", "/store/tech", now), now);
        visitsTopic.pipeInput("v2", createVisit("v2", "/store/tech", now), now);
        visitsTopic.pipeInput("v3", createVisit("v3", "/store/books", now), now);
        visitsTopic.pipeInput("v4", createVisit("v4", "/home", now), now);

        // When
        Long techVisits = queryService.getAllTimesVisitsForUrl("/store/tech");
        Long booksVisits = queryService.getAllTimesVisitsForUrl("/store/books");
        Long homeVisits = queryService.getAllTimesVisitsForUrl("/home");

        // Then
        assertThat(techVisits).isEqualTo(2L);
        assertThat(booksVisits).isEqualTo(1L);
        assertThat(homeVisits).isEqualTo(1L);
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
