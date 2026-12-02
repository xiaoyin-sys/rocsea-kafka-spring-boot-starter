// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.listener;

import com.rocsea.kafka.config.KafkaTopicProtocol;
import com.rocsea.kafka.handler.RocseaKafkaOffsetSkipHandler;
import com.rocsea.kafka.model.KafkaMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.BatchAcknowledgingMessageListener;
import org.springframework.kafka.support.Acknowledgment;

import java.util.ArrayList;
import java.util.List;

/**
 * Kafka 批量消息监听器
 *
 * @author Yinpenghai
 */
public class KafkaBatchMessageListener implements BatchAcknowledgingMessageListener<Object, Object> {

    private static final Logger logger = LoggerFactory.getLogger(KafkaBatchMessageListener.class);

    private final RocseaBatchOrderlyListener listener;
    private final RocseaKafkaOffsetSkipHandler offsetSkipHandler;
    private final String groupId;
    private final String instanceKey;

    /**
     * 构造函数
     *
     * @param listener 监听器
     * @param offsetSkipHandler offset跳过处理器
     * @param groupId 消费者组ID
     * @param instanceKey 实例标识（通常来自 bootstrap.servers 的 host 部分）
     */
    public KafkaBatchMessageListener(RocseaBatchOrderlyListener listener,
                                   RocseaKafkaOffsetSkipHandler offsetSkipHandler,
                                   String groupId,
                                   String instanceKey) {
        this.listener = listener;
        this.offsetSkipHandler = offsetSkipHandler;
        this.groupId = groupId;
        this.instanceKey = instanceKey;
    }

    @Override
    public void onMessage(List<ConsumerRecord<Object, Object>> data, Acknowledgment acknowledgment) {
        if (data == null || data.isEmpty()) {
            acknowledgment.acknowledge();
            return;
        }

        List<KafkaMessage> messages = new ArrayList<>();
        int totalCount = data.size();
        int skippedCount = 0;
        String topic = data.get(0).topic();

        for (ConsumerRecord<Object, Object> record : data) {
            // 跳过rocsea特定的消息
            if (!isRecordValid(record)) {
                continue;
            }

            // 检查是否需要跳过此消息
            if (shouldSkipMessage(record)) {
                skippedCount++;
                logSkippedMessage(record);
                continue;
            }

            // 转换 ConsumerRecord 为 KafkaMessage
            KafkaMessage kafkaMessage = new KafkaMessage(
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    record.timestamp(),
                    record.key() != null ? record.key().toString() : null,
                    record.value() != null ? record.value().toString() : null
            );
            messages.add(kafkaMessage);
        }

        // 记录跳过统计信息
        if (skippedCount > 0) {
            offsetSkipHandler.logSkipStatistics(groupId, topic, skippedCount, totalCount);
        }

        if(!messages.isEmpty()){
            // 调用使用者定义的 onMessage 处理消息
            listener.onMessage(messages);
        }

        // 手动ACK
        acknowledgment.acknowledge();
    }

    /**
     * 检查记录是否有效（排除rocsea特定消息）
     */
    private boolean isRecordValid(ConsumerRecord<?, ?> record) {
        Object value = record.value();
        return value != null && !KafkaTopicProtocol.CREATE_TOPIC_MESSAGE.equals(value.toString());
    }

    /**
     * 检查是否应该跳过此消息
     */
    private boolean shouldSkipMessage(ConsumerRecord<Object, Object> record) {
        if (offsetSkipHandler == null) {
            return false;
        }

        return offsetSkipHandler.shouldSkip(
            instanceKey,
            groupId,
            record.topic(),
            record.partition(),
            record.offset()
        );
    }

    /**
     * 记录跳过的消息
     */
    private void logSkippedMessage(ConsumerRecord<Object, Object> record) {
        logger.warn("[RocseaOffsetSkip] 跳过消息: instanceKey={}, groupId={}, topic={}, partition={}, offset={}",
                   instanceKey, groupId, record.topic(), record.partition(), record.offset());
    }
}
