package com.esgi.kafka.tp02;

import com.esgi.kafka.tp02.api.StoresQueryService;
import com.esgi.kafka.tp02.topology.StreamProcessing;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;

import java.util.Properties;
import java.util.concurrent.CountDownLatch;

/**
 * Application principale pour exécuter le traitement de stream de visites.
 */
@Slf4j
public class VisitStreamApp {

    private final KafkaStreams streams;
    private final StoresQueryService queryService;

    public VisitStreamApp(Properties config) {
        StreamProcessing streamProcessing = new StreamProcessing();
        Topology topology = streamProcessing.buildTopology();

        this.streams = new KafkaStreams(topology, config);
        this.queryService = new StoresQueryService(streams);
    }

    /**
     * Démarre l'application Kafka Streams.
     */
    public void start() {
        final CountDownLatch latch = new CountDownLatch(1);

        // Attacher un shutdown hook pour arrêter proprement l'application
        Runtime.getRuntime().addShutdownHook(new Thread("streams-shutdown-hook") {
            @Override
            public void run() {
                streams.close();
                latch.countDown();
            }
        });

        try {
            streams.start();
            log.info("Application Kafka Streams démarrée");
            latch.await();
        } catch (Throwable e) {
            log.error("Erreur lors de l'exécution de l'application", e);
            System.exit(1);
        }
    }

    /**
     * Arrête l'application Kafka Streams.
     */
    public void stop() {
        streams.close();
        log.info("Application Kafka Streams arrêtée");
    }

    /**
     * @return le service pour interroger les stores
     */
    public StoresQueryService getQueryService() {
        return queryService;
    }

    /**
     * @return l'instance KafkaStreams
     */
    public KafkaStreams getStreams() {
        return streams;
    }

    /**
     * Point d'entrée de l'application.
     */
    public static void main(String[] args) {
        Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "visit-stream-app");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        config.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG,
                org.apache.kafka.common.serialization.Serdes.String().getClass());
        config.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG,
                org.apache.kafka.common.serialization.Serdes.String().getClass());

        VisitStreamApp app = new VisitStreamApp(config);
        app.start();
    }
}
