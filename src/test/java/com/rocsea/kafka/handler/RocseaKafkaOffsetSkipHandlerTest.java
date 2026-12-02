// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.handler;

import com.rocsea.kafka.config.RocseaKafkaOffsetSkipProperties;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RocseaKafkaOffsetSkipHandlerTest {

    @Test
    void shouldMatchOffsetRuleByInstanceGroupTopicAndPartition() {
        RocseaKafkaOffsetSkipHandler handler = handlerWithRule(
                "broker-a.sync-group.datasync_plus-db_table.0", 100L);

        assertTrue(handler.shouldSkip("broker-a", "sync-group", "datasync_plus-db_table", 0, 99L));
        assertFalse(handler.shouldSkip("broker-a", "sync-group", "datasync_plus-db_table", 0, 100L));
        assertTrue(handler.isLastSkippedMessage("broker-a", "sync-group", "datasync_plus-db_table", 0, 99L));
    }

    @Test
    void shouldFallbackToCompatInstanceKeyWhenInstanceSpecificRuleIsMissing() {
        RocseaKafkaOffsetSkipHandler handler = handlerWithRule(
                "broker-a.sync-group.datasync_plus-db_table.0", 100L);

        assertFalse(handler.shouldSkip("broker-b", "sync-group", "datasync_plus-db_table", 0, 1L));

        RocseaKafkaOffsetSkipHandler legacyHandler = handlerWithRule(
                "compat.sync-group.datasync_plus-db_table.0", 100L);
        assertTrue(legacyHandler.shouldSkip("broker-a", "sync-group", "datasync_plus-db_table", 0, 1L));
    }

    @Test
    void shouldPreferInstanceSpecificRuleOverLegacyRule() {
        RocseaKafkaOffsetSkipProperties properties = new RocseaKafkaOffsetSkipProperties();
        Map<String, Long> config = new HashMap<>();
        config.put("compat.sync-group.datasync_plus-db_table.0", 100L);
        config.put("broker-a.sync-group.datasync_plus-db_table.0", 10L);
        properties.setConfig(config);
        RocseaKafkaOffsetSkipHandler handler = new RocseaKafkaOffsetSkipHandler(properties);

        assertFalse(handler.shouldSkip("broker-a", "sync-group", "datasync_plus-db_table", 0, 10L));
        assertTrue(handler.shouldSkip("broker-a", "sync-group", "datasync_plus-db_table", 0, 9L));
    }

    private RocseaKafkaOffsetSkipHandler handlerWithRule(String key, long offset) {
        RocseaKafkaOffsetSkipProperties properties = new RocseaKafkaOffsetSkipProperties();
        Map<String, Long> config = new HashMap<>();
        config.put(key, offset);
        properties.setConfig(config);
        return new RocseaKafkaOffsetSkipHandler(properties);
    }
}
