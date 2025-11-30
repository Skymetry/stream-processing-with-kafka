package com.esgi.kafka.tp02.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.OffsetDateTime;

/**
 * Représente un événement de visite d'une page web.
 * Contient l'identifiant de la visite, le timestamp, l'IP source et l'URL visitée.
 *
 * @param id        Identifiant unique de la visite
 * @param timestamp Timestamp de la visite
 * @param sourceIp  Adresse IP source de l'utilisateur
 * @param url       URL de la page visitée (exemples: /home, /store/tech/phones, /store/books, etc.)
 */
public record Visit(
        @JsonProperty("_id") String id,
        @JsonProperty("timestamp") OffsetDateTime timestamp,
        @JsonProperty("sourceIp") String sourceIp,
        @JsonProperty("url") String url
) {
    /**
     * Extrait la catégorie de l'URL.
     * Pour les URLs commençant par /store, retourne la deuxième partie de l'URL.
     * Par exemple: /store/tech/phones retourne "tech"
     *
     * @return la catégorie ou null si l'URL ne commence pas par /store
     */
    @JsonIgnore
    public String getCategory() {
        return switch (url) {
            case null -> null;
            case String s when s.startsWith("/store/") -> {
                var parts = s.split("/");
                yield parts.length >= 3 ? parts[2] : null;
            }
            default -> null;
        };
    }
}
