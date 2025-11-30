package com.esgi.kafka.tp02.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.OffsetDateTime;

/**
 * Représente une métrique de performance associée à une visite.
 * Contient l'identifiant (correspondant à une visite), le timestamp et la latence.
 *
 * @param id        Identifiant de la métrique (correspond à l'ID de la visite associée)
 * @param timestamp Timestamp de la métrique
 * @param latency   Latence de chargement de la page en millisecondes
 */
public record Metric(
        @JsonProperty("_id") String id,
        @JsonProperty("timestamp") OffsetDateTime timestamp,
        @JsonProperty("latency") Long latency
) {}
