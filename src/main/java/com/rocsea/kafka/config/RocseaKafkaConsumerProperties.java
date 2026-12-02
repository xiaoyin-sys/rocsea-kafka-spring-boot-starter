// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.config;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.core.env.Environment;
import org.springframework.util.StringUtils;

import javax.annotation.PostConstruct;

/**
 * Rocsea Kafka 消费者配置属性
 *
 * 该类用于配置 Rocsea Kafka 消费者的相关参数
 * 支持新旧两种配置方式：
 * - 新：rocsea.kafka.bootstrap-servers (推荐，兼容 Nacos)
 * - 旧：rocsea.kafka.bootstrap.servers (兼容旧版本)
 *
 * @author Yinpenghai
 */
@ConfigurationProperties(prefix = "rocsea.kafka")
public class RocseaKafkaConsumerProperties {

    @Autowired
    private Environment environment;

    /**
     * Kafka 服务器地址
     */
    private String bootstrapServers;

    /**
     * 每次poll的最大记录数，默认20
     */
    private String maxPollRecords = "20";

    /**
     * 偏移量重置策略，默认latest
     */
    private String autoOffsetReset = "latest";

    /**
     * 心跳间隔时间（毫秒），默认9000
     */
    private String heartbeatIntervalMs = "9000";

    /**
     * 会话超时时间（毫秒），默认30000
     */
    private String sessionTimeoutMs = "30000";

    /**
     * 最大poll间隔时间（毫秒），默认300000
     */
    private String maxPollIntervalMs = "300000";

    /**
     * 最小fetch字节数，默认1024
     */
    private String fetchMinBytes = "1024";


    /**
     * 最大fetch等待时间（毫秒），默认500
     */
    private String fetchMaxWaitMs = "500";

    /**
     * 初始化方法，处理新旧配置的兼容性
     */
    @PostConstruct
    public void init() {
        bootstrapServers = resolveWithLegacy("rocsea.kafka.bootstrap-servers", "rocsea.kafka.bootstrap.servers", bootstrapServers);
        maxPollRecords = resolveWithLegacy("rocsea.kafka.max-poll-records", "rocsea.kafka.max.poll.records", maxPollRecords);
        autoOffsetReset = resolveWithLegacy("rocsea.kafka.auto-offset-reset", "rocsea.kafka.auto.offset.reset", autoOffsetReset);
        heartbeatIntervalMs = resolveWithLegacy("rocsea.kafka.heartbeat-interval-ms", "rocsea.kafka.heartbeat.interval.ms", heartbeatIntervalMs);
        sessionTimeoutMs = resolveWithLegacy("rocsea.kafka.session-timeout-ms", "rocsea.kafka.session.timeout.ms", sessionTimeoutMs);
        maxPollIntervalMs = resolveWithLegacy("rocsea.kafka.max-poll-interval-ms", "rocsea.kafka.max.poll.interval.ms", maxPollIntervalMs);
    }

    /**
     * 新格式配置显式存在时必须优先，即使它的值与默认值相同。
     * 这是配置迁移期间的关键约束：旧格式可能残留在公共 Nacos 配置中，不能覆盖业务方明确声明的新格式。
     */
    private String resolveWithLegacy(String currentKey, String legacyKey, String boundValue) {
        String current = environment.getProperty(currentKey);
        if (StringUtils.hasText(current)) {
            return current;
        }
        String legacy = environment.getProperty(legacyKey);
        return StringUtils.hasText(legacy) ? legacy : boundValue;
    }

    public String getBootstrapServers() {
        return bootstrapServers;
    }

    public void setBootstrapServers(String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
    }

    public String getMaxPollRecords() {
        return maxPollRecords;
    }

    public void setMaxPollRecords(String maxPollRecords) {
        this.maxPollRecords = maxPollRecords;
    }

    public String getAutoOffsetReset() {
        return autoOffsetReset;
    }

    public void setAutoOffsetReset(String autoOffsetReset) {
        this.autoOffsetReset = autoOffsetReset;
    }

    public String getHeartbeatIntervalMs() {
        return heartbeatIntervalMs;
    }

    public void setHeartbeatIntervalMs(String heartbeatIntervalMs) {
        this.heartbeatIntervalMs = heartbeatIntervalMs;
    }

    public String getSessionTimeoutMs() {
        return sessionTimeoutMs;
    }

    public void setSessionTimeoutMs(String sessionTimeoutMs) {
        this.sessionTimeoutMs = sessionTimeoutMs;
    }

    public String getMaxPollIntervalMs() {
        return maxPollIntervalMs;
    }

    public void setMaxPollIntervalMs(String maxPollIntervalMs) {
        this.maxPollIntervalMs = maxPollIntervalMs;
    }

    public String getFetchMinBytes() {
        return fetchMinBytes;
    }

    public void setFetchMinBytes(String fetchMinBytes) {
        this.fetchMinBytes = fetchMinBytes;
    }

    public String getFetchMaxWaitMs() {
        return fetchMaxWaitMs;
    }

    public void setFetchMaxWaitMs(String fetchMaxWaitMs) {
        this.fetchMaxWaitMs = fetchMaxWaitMs;
    }

}
