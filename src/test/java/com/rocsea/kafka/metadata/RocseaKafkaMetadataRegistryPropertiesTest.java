// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.metadata;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

class RocseaKafkaMetadataRegistryPropertiesTest {

    @Test
    void shouldHaveNoDefaultServiceUrl() {
        RocseaKafkaMetadataRegistryProperties properties = new RocseaKafkaMetadataRegistryProperties();

        assertFalse(properties.isEnabled());
        assertNull(properties.getBaseUrl());
        assertNull(properties.getUrl());
    }

    @Test
    void shouldBuildRegistryUrlFromCustomBaseUrl() {
        RocseaKafkaMetadataRegistryProperties properties = new RocseaKafkaMetadataRegistryProperties();
        properties.setBaseUrl("https://registry.example/custom-extension/");

        assertEquals("https://registry.example/custom-extension/internal/kafka/offset/config",
                properties.getUrl());
    }

    @Test
    void shouldHaveNoServiceUrlWhenBaseUrlIsBlank() {
        RocseaKafkaMetadataRegistryProperties properties = new RocseaKafkaMetadataRegistryProperties();
        properties.setBaseUrl(" ");

        assertNull(properties.getUrl());
    }
}
