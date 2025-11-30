package com.esgi.kafka.tp02.model;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class LatencyStatsTest {

    @Test
    void shouldCalculateAverageLatency() {
        // Given
        LatencyStats stats = new LatencyStats(4L, 400L);

        // When
        double average = stats.getAverageLatency();

        // Then
        assertThat(average).isEqualTo(100.0);
    }

    @Test
    void shouldReturnZeroForNoVisits() {
        // Given
        LatencyStats stats = new LatencyStats(0L, 0L);

        // When
        double average = stats.getAverageLatency();

        // Then
        assertThat(average).isEqualTo(0.0);
    }

    @Test
    void shouldReturnZeroForNullCount() {
        // Given
        LatencyStats stats = new LatencyStats(null, 100L);

        // When
        double average = stats.getAverageLatency();

        // Then
        assertThat(average).isEqualTo(0.0);
    }

    @Test
    void shouldAddLatencyToExistingStats() {
        // Given
        LatencyStats stats = new LatencyStats(2L, 200L);

        // When
        LatencyStats newStats = stats.add(150L);

        // Then
        assertThat(newStats.count()).isEqualTo(3L);
        assertThat(newStats.totalLatency()).isEqualTo(350L);
        assertThat(newStats.getAverageLatency()).isEqualTo(350.0 / 3.0);
    }

    @Test
    void shouldAddLatencyToEmptyStats() {
        // Given
        LatencyStats stats = new LatencyStats(null, null);

        // When
        LatencyStats newStats = stats.add(100L);

        // Then
        assertThat(newStats.count()).isEqualTo(1L);
        assertThat(newStats.totalLatency()).isEqualTo(100L);
        assertThat(newStats.getAverageLatency()).isEqualTo(100.0);
    }
}
