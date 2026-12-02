// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.handler;

import com.rocsea.kafka.config.RocseaKafkaOffsetSkipProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Rocsea Kafka Offset Skip 处理器
 *
 * 负责判断指定的消息是否应该被跳过
 *
 * @author Yinpenghai
 */
public class RocseaKafkaOffsetSkipHandler {

    private static final Logger logger = LoggerFactory.getLogger(RocseaKafkaOffsetSkipHandler.class);
    private static final String COMPAT_INSTANCE_KEY = "compat";
    private final RocseaKafkaOffsetSkipProperties properties;

    public RocseaKafkaOffsetSkipHandler(RocseaKafkaOffsetSkipProperties properties) {
        this.properties = properties;
    }

    /**
     * 按 Kafka 实例、消费组、Topic 和分区精确查询跳位点规则。
     *
     * <p>同一个 Topic 可能部署在不同 Kafka 实例中，跳过历史数据属于实例级运维动作；因此
     * 四段新格式优先；未配置时兼容以 {@code compat} 作为实例标识的历史规则，避免存量应用
     * 升级后跳位点规则失效，同时避免裸三段 Key 在多实例场景中含义不明确。</p>
     */
    private Long getConfiguredOffset(String instanceKey, String groupId, String topic, int partition) {
        if (properties == null || properties.getConfig() == null) {
            return null;
        }

        String key = String.format("%s.%s.%s.%d", instanceKey, groupId, topic, partition);
        Long configuredOffset = properties.getConfig().get(key);
        if (configuredOffset != null) {
            return configuredOffset;
        }
        String legacyKey = String.format("%s.%s.%s.%d", COMPAT_INSTANCE_KEY, groupId, topic, partition);
        return properties.getConfig().get(legacyKey);
    }

    /**
     * 判断指定的消息是否应该跳过
     *
     * @param instanceKey 实例标识（用于多集群/多实例隔离）
     * @param groupId   消费者组ID
     * @param topic     主题名称（已包含前缀）
     * @param partition 分区号
     * @param offset    当前消息的offset
     * @return true表示应该跳过，false表示不应该跳过
     */
    public boolean shouldSkip(String instanceKey, String groupId, String topic, int partition, long offset) {
        Long configuredOffset = getConfiguredOffset(instanceKey, groupId, topic, partition);

        boolean shouldSkip = configuredOffset != null && offset < configuredOffset;

        if (shouldSkip) {
            logger.debug("[RocseaOffsetSkip] 消息将被跳过: instanceKey={}, groupId={}, topic={}, partition={}, offset={}, configuredOffset={}",
                        instanceKey, groupId, topic, partition, offset, configuredOffset);
        }

        return shouldSkip;
    }

    /**
     * 判断是否为配置范围内的最后一条消息
     *
     * @param instanceKey 实例标识（用于多集群/多实例隔离）
     * @param groupId   消费者组ID
     * @param topic     主题名称（已包含前缀）
     * @param partition 分区号
     * @param offset    当前消息的offset
     * @return true表示为最后一条跳过消息，false表示不是
     */
    public boolean isLastSkippedMessage(String instanceKey, String groupId, String topic, int partition, long offset) {
        Long configuredOffset = getConfiguredOffset(instanceKey, groupId, topic, partition);

        // 如果当前offset是配置的跳过范围内的最后一个
        return configuredOffset != null && offset == configuredOffset - 1;
    }

    /**
     * 记录跳过消息的统计信息
     *
     * @param groupId   消费者组ID
     * @param topic     主题名称
     * @param skippedCount 跳过的消息数量
     * @param totalCount   总消息数量
     */
    public void logSkipStatistics(String groupId, String topic, int skippedCount, int totalCount) {
        if (skippedCount > 0) {
            logger.warn("[RocseaOffsetSkip] 批量消息跳过统计: groupId={}, topic={}, 跳过={}/{}, 处理={}",
                       groupId, topic, skippedCount, totalCount, totalCount - skippedCount);
        }
    }
}
