// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.metadata;

import com.rocsea.kafka.model.RegistryRequest;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;

import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.RejectedExecutionException;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;

class RocseaKafkaMetadataRegistryRegistrarTest {

    @Test
    void shouldNotBlockListenerStartupWhenMetadataTaskIsRejected() {
        RocseaKafkaMetadataRegistryRegistrar registrar = new RocseaKafkaMetadataRegistryRegistrar(
                request -> { }, task -> {
                    throw new RejectedExecutionException("queue is full");
                });

        assertDoesNotThrow(() -> registrar.registerAsync("instance", "group", new String[]{"topic"}, null));
    }

    @Test
    void shouldUseApplicationNameFromEnvironment() {
        AtomicReference<RegistryRequest> capturedRequest = new AtomicReference<>();
        RocseaKafkaMetadataRegistryRegistrar registrar = new RocseaKafkaMetadataRegistryRegistrar(
                capturedRequest::set, Runnable::run);
        registrar.setEnvironment(new MockEnvironment().withProperty("spring.application.name", "metadata-test"));

        registrar.registerAsync("instance", "group", new String[]{"topic"}, null);

        assertEquals("metadata-test", capturedRequest.get().getAppName());
    }
}
