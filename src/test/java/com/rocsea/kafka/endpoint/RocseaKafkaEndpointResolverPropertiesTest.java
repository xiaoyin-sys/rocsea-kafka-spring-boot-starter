// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.endpoint;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RocseaKafkaEndpointResolverPropertiesTest {

    @Test
    void shouldHaveNoDefaultServiceUrl() {
        RocseaKafkaEndpointResolverProperties properties = new RocseaKafkaEndpointResolverProperties();

        assertTrue(properties.isFailFast());
        assertNull(properties.getBaseUrl());
        assertNull(properties.getUrl());
    }

    @Test
    void shouldBuildResolverUrlFromCustomBaseUrl() {
        RocseaKafkaEndpointResolverProperties properties = new RocseaKafkaEndpointResolverProperties();
        properties.setBaseUrl("https://resolver.example/custom-core/");

        assertEquals("https://resolver.example/custom-core/internal/sync/tables/kafka-endpoints/resolve",
                properties.getUrl());
    }

    @Test
    void shouldHaveNoServiceUrlWhenBaseUrlIsBlank() {
        RocseaKafkaEndpointResolverProperties properties = new RocseaKafkaEndpointResolverProperties();
        properties.setBaseUrl(" ");

        assertNull(properties.getUrl());
    }

    @Test
    void shouldBindFailFastFromExternalConfiguration() {
        MapConfigurationPropertySource source = new MapConfigurationPropertySource(
                Collections.singletonMap("rocsea.kafka.endpoint-resolver.fail-fast", "false"));

        RocseaKafkaEndpointResolverProperties properties = new Binder(source)
                .bind("rocsea.kafka.endpoint-resolver",
                        Bindable.of(RocseaKafkaEndpointResolverProperties.class))
                .get();

        assertFalse(properties.isFailFast());
    }
}
