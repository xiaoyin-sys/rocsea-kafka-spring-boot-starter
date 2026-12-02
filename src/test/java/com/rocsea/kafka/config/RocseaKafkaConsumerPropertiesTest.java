// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.config;

import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.assertEquals;

class RocseaKafkaConsumerPropertiesTest {

    @Test
    void shouldPreferExplicitCurrentPropertyEvenWhenItEqualsDefaultValue() {
        RocseaKafkaConsumerProperties properties = propertiesWithEnvironment(new MockEnvironment()
                .withProperty("rocsea.kafka.max-poll-records", "20")
                .withProperty("rocsea.kafka.max.poll.records", "500")
                .withProperty("rocsea.kafka.auto-offset-reset", "latest")
                .withProperty("rocsea.kafka.auto.offset.reset", "earliest"));

        properties.init();

        assertEquals("20", properties.getMaxPollRecords());
        assertEquals("latest", properties.getAutoOffsetReset());
    }

    @Test
    void shouldUseLegacyPropertyOnlyWhenCurrentPropertyIsAbsent() {
        RocseaKafkaConsumerProperties properties = propertiesWithEnvironment(new MockEnvironment()
                .withProperty("rocsea.kafka.max.poll.records", "500"));

        properties.init();

        assertEquals("500", properties.getMaxPollRecords());
    }

    private RocseaKafkaConsumerProperties propertiesWithEnvironment(MockEnvironment environment) {
        RocseaKafkaConsumerProperties properties = new RocseaKafkaConsumerProperties();
        ReflectionTestUtils.setField(properties, "environment", environment);
        return properties;
    }
}
