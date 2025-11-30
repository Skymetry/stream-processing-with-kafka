package com.esgi.kafka.tp02.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Représente des statistiques agrégées de latence.
 * Utilisé pour calculer la latence moyenne.
 *
 * @param count        Nombre total de visites
 * @param totalLatency Somme totale des latences en millisecondes
 */
public record LatencyStats(
        @JsonProperty("count") Long count,
        @JsonProperty("totalLatency") Long totalLatency
) {
    /**
     * Calcule la latence moyenne
     *
     * @return la latence moyenne en millisecondes, ou 0 si aucune visite
     */
    @JsonIgnore
    public double getAverageLatency() {
        return (count == null || count == 0) ? 0.0 : (double) totalLatency / count;
    }

    /**
     * Ajoute une nouvelle latence aux statistiques
     *
     * @param latency la latence à ajouter
     * @return une nouvelle instance de LatencyStats avec les valeurs mises à jour
     */
    public LatencyStats add(Long latency) {
        var newCount = (count != null ? count : 0L) + 1;
        var newTotalLatency = (totalLatency != null ? totalLatency : 0L) + latency;
        return new LatencyStats(newCount, newTotalLatency);
    }
}
