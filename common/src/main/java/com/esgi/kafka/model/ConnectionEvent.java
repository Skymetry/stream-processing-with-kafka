package com.esgi.kafka.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.OffsetDateTime;

/**
 * Représente un événement de connexion utilisateur.
 * Contient les informations d'identification et le timestamp de l'événement.
 *
 * @param id        Identifiant unique de l'événement (UUID)
 * @param firstName Prénom de l'utilisateur
 * @param lastName  Nom de famille de l'utilisateur
 * @param timestamp Timestamp de l'événement
 */
public record ConnectionEvent(
        @JsonProperty("_id") String id,
        @JsonProperty("firstName") String firstName,
        @JsonProperty("lastName") String lastName,
        @JsonProperty("timestamp") OffsetDateTime timestamp
) {}
