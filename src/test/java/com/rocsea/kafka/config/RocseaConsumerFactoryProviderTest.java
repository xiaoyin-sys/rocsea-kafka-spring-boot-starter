// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class RocseaConsumerFactoryProviderTest {

    @Test
    void shouldInitializeWithoutGlobalAddressAndReuseEndpointFactory() {
        RocseaKafkaConsumerProperties properties = new RocseaKafkaConsumerProperties();
        RocseaConsumerFactoryProvider provider = new RocseaConsumerFactoryProvider(properties);

        ConsumerFactory<Object, Object> first = provider.getConsumerFactory("broker-a:9092");
        ConsumerFactory<Object, Object> second = provider.getConsumerFactory("broker-a:9092");

        assertSame(first, second);
        assertEquals("broker-a:9092", configuration(first).get(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG));
        ConsumerConfig config = new ConsumerConfig(configuration(first));
        assertEquals(Collections.singletonList(CustomHashModAssignor.class.getName()),
                config.getList(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG));
        assertThrows(IllegalStateException.class, provider::getConsumerFactory);
    }

    @Test
    void tuningAddressShouldTakePriorityAndUseIndependentFactory() {
        RocseaKafkaConsumerProperties properties = new RocseaKafkaConsumerProperties();
        properties.setBootstrapServers("global:9092");
        RocseaConsumerFactoryProvider provider = new RocseaConsumerFactoryProvider(properties);
        RocseaKafkaConsumerTuning tuning = new RocseaKafkaConsumerTuning();
        tuning.setBootstrapServers("tuning:9092");

        ConsumerFactory<Object, Object> first = provider.createConsumerFactory(tuning);
        ConsumerFactory<Object, Object> second = provider.createConsumerFactory(tuning);

        assertNotSame(first, second);
        assertEquals("tuning:9092", configuration(first).get(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG));
    }

    @Test
    void explicitEndpointShouldOverrideEmptyTuningAddressAndKeepTuningParameters() {
        RocseaKafkaConsumerTuning tuning = new RocseaKafkaConsumerTuning();
        tuning.setMaxPollRecords(100);

        ConsumerFactory<Object, Object> factory = new RocseaConsumerFactoryProvider(new RocseaKafkaConsumerProperties())
                .createConsumerFactory(tuning, "resolved:9092");

        assertEquals("resolved:9092", configuration(factory).get(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG));
        assertEquals(100, configuration(factory).get(ConsumerConfig.MAX_POLL_RECORDS_CONFIG));
    }

    @Test
    void tuningShouldFallbackToGlobalAndFailWhenBothMissing() {
        RocseaKafkaConsumerProperties configured = new RocseaKafkaConsumerProperties();
        configured.setBootstrapServers("global:9092");
        ConsumerFactory<Object, Object> factory = new RocseaConsumerFactoryProvider(configured)
                .createConsumerFactory(new RocseaKafkaConsumerTuning());
        assertEquals("global:9092", configuration(factory).get(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG));

        RocseaConsumerFactoryProvider missing = new RocseaConsumerFactoryProvider(new RocseaKafkaConsumerProperties());
        assertThrows(IllegalStateException.class,
                () -> missing.createConsumerFactory(new RocseaKafkaConsumerTuning()));
    }

    @SuppressWarnings("unchecked")
    private java.util.Map<String, Object> configuration(ConsumerFactory<Object, Object> factory) {
        return ((DefaultKafkaConsumerFactory<Object, Object>) factory).getConfigurationProperties();
    }
}
