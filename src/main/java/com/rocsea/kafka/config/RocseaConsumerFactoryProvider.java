// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.util.StringUtils;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Rocsea 专用 ConsumerFactory 提供器。
 *
 * <p>注意：这个类本身可以作为 Spring Bean 注册，但它<strong>不会</strong>把 ConsumerFactory 注册为 Spring Bean，
 * 从而避免影响宿主应用的 spring-kafka 默认自动装配。</p>
 * @author Yinpenghai
 */
public class RocseaConsumerFactoryProvider {

    private final RocseaKafkaConsumerProperties properties;

    /**
     * 懒初始化缓存；避免每次注册 listener 都创建一个新的 factory。
     */
    private final Map<String, ConsumerFactory<Object, Object>> endpointFactories = new ConcurrentHashMap<>();

    public RocseaConsumerFactoryProvider(RocseaKafkaConsumerProperties properties) {
        this.properties = properties;
    }

    public ConsumerFactory<Object, Object> getConsumerFactory() {
        return getConsumerFactory(properties.getBootstrapServers(), "全局 rocsea.kafka.bootstrap-servers");
    }

    /** 返回原始全局地址，供已完成水印语义判断的策略显式选择地址来源。 */
    public String getGlobalBootstrapServers() {
        return properties.getBootstrapServers();
    }

    /** 按最终端点地址复用使用公共消费参数的工厂。 */
    public ConsumerFactory<Object, Object> getConsumerFactory(String bootstrapServers) {
        return getConsumerFactory(bootstrapServers, "Topic 端点解析结果");
    }

    private ConsumerFactory<Object, Object> getConsumerFactory(String bootstrapServers, String source) {
        String address = requireBootstrapServers(bootstrapServers, source);
        return endpointFactories.computeIfAbsent(address,
                key -> new DefaultKafkaConsumerFactory<>(buildConsumerProps(key)));
    }

    /**
     * 为单个监听器创建一个新的 ConsumerFactory，并覆盖 tuning 中包含的参数。
     *
     * <p>注意：这里不会复用 {@link #getConsumerFactory()} 的缓存实例。</p>
     */
    public ConsumerFactory<Object, Object> createConsumerFactory(RocseaKafkaConsumerTuning tuning) {
        if (tuning == null) {
            return new DefaultKafkaConsumerFactory<>(buildConsumerProps(
                    requireBootstrapServers(properties.getBootstrapServers(), "全局 rocsea.kafka.bootstrap-servers")));
        }
        String bootstrapServers = StringUtils.hasText(tuning.getBootstrapServers())
                ? tuning.getBootstrapServers() : properties.getBootstrapServers();
        return createConsumerFactory(tuning, bootstrapServers);
    }

    /**
     * 使用指定的最终地址创建带调优参数的独立工厂。
     *
     * <p>调优参数与地址来源是两个独立维度：默认水印 Topic 在调优未指定地址时需要由
     * 端点解析服务 决定实际集群，非默认水印才允许使用全局地址。因此调用方必须在完成地址选择后
     * 传入该地址，避免工厂提供器绕过监听注册策略而静默回退到错误集群。</p>
     */
    public ConsumerFactory<Object, Object> createConsumerFactory(RocseaKafkaConsumerTuning tuning,
                                                                  String bootstrapServers) {
        if (tuning == null) {
            throw new IllegalArgumentException("RocseaKafkaConsumerTuning 不能为空");
        }
        Map<String, Object> props = buildConsumerProps(
                requireBootstrapServers(bootstrapServers, "consumerTuningBeanName 对应配置或已选择的监听地址"));
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, tuning.getMaxPollRecords());
        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, tuning.getFetchMinBytes());
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, tuning.getFetchMaxWaitMs());
        return new DefaultKafkaConsumerFactory<>(props);
    }

    /**
     * 从 ConsumerFactory 的配置中解析 instanceKey：
     * 取 bootstrap.servers 的第一个地址的 host 部分（先按逗号取第一个 server，再按冒号取 host）。
     */
    public String resolveInstanceKey(ConsumerFactory<?, ?> consumerFactory) {
        if (consumerFactory instanceof DefaultKafkaConsumerFactory) {
            Map<String, Object> props = ((DefaultKafkaConsumerFactory<?, ?>) consumerFactory).getConfigurationProperties();
            Object bootstrap = props.get(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG);
            return extractInstanceKeyFromBootstrap(bootstrap);
        }
        return "";
    }

    private String extractInstanceKeyFromBootstrap(Object bootstrap) {
        if (bootstrap == null) {
            return "";
        }

        String raw;
        if (bootstrap instanceof List && !((List<?>) bootstrap).isEmpty()) {
            Object first = ((List<?>) bootstrap).get(0);
            raw = first == null ? "" : String.valueOf(first);
        } else {
            raw = String.valueOf(bootstrap);
        }

        if (!StringUtils.hasText(raw)) {
            return "";
        }

        String firstServer = raw.split(",")[0].trim();
        if (!StringUtils.hasText(firstServer)) {
            return "";
        }

        return firstServer.split(":")[0].trim();
    }

    private Map<String, Object> buildConsumerProps(String bootstrapServers) {
        Map<String, Object> props = new HashMap<>();

        // 基础配置
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        // 消费者行为配置
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, properties.getAutoOffsetReset());
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, properties.getMaxPollRecords());

        // 心跳和会话配置
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, properties.getHeartbeatIntervalMs());
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, properties.getSessionTimeoutMs());
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, properties.getMaxPollIntervalMs());

        // 数据拉取配置
        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, properties.getFetchMinBytes());
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, properties.getFetchMaxWaitMs());

        // 自定义分区分配策略
        props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
                CustomHashModAssignor.class.getName());

        return props;
    }

    private String requireBootstrapServers(String bootstrapServers, String source) {
        if (!StringUtils.hasText(bootstrapServers)) {
            throw new IllegalStateException("Kafka bootstrap servers 为空，配置来源=" + source);
        }
        return bootstrapServers.trim();
    }
}
