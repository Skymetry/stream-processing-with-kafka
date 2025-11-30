package com.esgi.kafka.tp02.model;

import org.junit.jupiter.api.Test;

import java.time.OffsetDateTime;

import static org.assertj.core.api.Assertions.assertThat;

class VisitTest {

    @Test
    void shouldExtractCategoryFromStoreUrl() {
        // Given
        Visit visit = new Visit(
                "visit-1",
                OffsetDateTime.now(),
                "192.168.1.1",
                "/store/tech/phones"
        );

        // When
        String category = visit.getCategory();

        // Then
        assertThat(category).isEqualTo("tech");
    }

    @Test
    void shouldExtractCategoryFromStoreUrlWithSingleLevel() {
        // Given
        Visit visit = new Visit(
                "visit-2",
                OffsetDateTime.now(),
                "192.168.1.1",
                "/store/books"
        );

        // When
        String category = visit.getCategory();

        // Then
        assertThat(category).isEqualTo("books");
    }

    @Test
    void shouldReturnNullCategoryForNonStoreUrl() {
        // Given
        Visit visit = new Visit(
                "visit-3",
                OffsetDateTime.now(),
                "192.168.1.1",
                "/home"
        );

        // When
        String category = visit.getCategory();

        // Then
        assertThat(category).isNull();
    }

    @Test
    void shouldReturnNullCategoryForStoreUrlWithoutCategory() {
        // Given
        Visit visit = new Visit(
                "visit-4",
                OffsetDateTime.now(),
                "192.168.1.1",
                "/store"
        );

        // When
        String category = visit.getCategory();

        // Then
        assertThat(category).isNull();
    }

    @Test
    void shouldReturnNullCategoryForNullUrl() {
        // Given
        Visit visit = new Visit(
                "visit-5",
                OffsetDateTime.now(),
                "192.168.1.1",
                null
        );

        // When
        String category = visit.getCategory();

        // Then
        assertThat(category).isNull();
    }
}
