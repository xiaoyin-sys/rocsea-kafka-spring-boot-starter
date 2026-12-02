// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.HashMap;
import java.util.Map;

/**
 * Rocsea Kafka Offset Skip 配置属性
 * 该类用于配置 Rocsea Kafka 消息跳过功能的相关参数
 *
 * @author Yinpenghai
 */
@ConfigurationProperties(prefix = "rocsea.kafka.offset-skip")
public class RocseaKafkaOffsetSkipProperties {

    private static final Logger logger = LoggerFactory.getLogger(RocseaKafkaOffsetSkipProperties.class);

    /**
     * key格式: instanceKey.groupId.topic.partition
     * value: 要跳过的 offset（跳过小于该值的所有消息）
     * instanceKey 由 starter 从当前消费者使用的 Kafka bootstrap 地址解析，用于隔离不同 Kafka 实例。
     * 示例配置:
     * rocsea.kafka.offset-skip.config.broker-a.my-group.datasync_plus-user-topic.0=1000
     * rocsea.kafka.offset-skip.config.broker-a.my-group.datasync_plus-user-topic.1=500
     * 历史兼容格式: compat.groupId.topic.partition；当新旧格式同时存在时优先使用实际 instanceKey 的新格式。
     */
    private Map<String, Long> config = new HashMap<>();

    public Map<String, Long> getConfig() {
        return config;
    }

    public void setConfig(Map<String, Long> config) {
        this.config = config;
        logger.info("RocseaKafkaOffsetSkipProperties config: {}", config);
    }

}
