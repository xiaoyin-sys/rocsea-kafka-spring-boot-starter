// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.listener;

import com.rocsea.kafka.model.KafkaMessage;

import java.util.List;

/**
 * 顺序消费
 *
 * @author Yinpenghai
 */
public interface RocseaBatchOrderlyListener extends RocseaOrderlyListener {
    /**
     * 批量消费
     * @param kafkaMessages 消息
     */
    void onMessage(List<KafkaMessage> kafkaMessages);
}
