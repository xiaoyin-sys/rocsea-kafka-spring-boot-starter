// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.model;

/**
 * 消息监听类型
 * @author Yinpenghai
 */
public enum MessageListenerType {
    /**
     * 对应 RocseaBatchOrderlyListener
     */
    BATCH_ORDERLY,

    /**
     * 未知的类型
     */
    UNKNOWN
}
