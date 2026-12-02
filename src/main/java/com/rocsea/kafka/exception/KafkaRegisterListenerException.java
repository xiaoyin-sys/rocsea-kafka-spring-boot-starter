// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.exception;

/**
 * Kafka监听异常
 *
 * @author Yinpenghai
 */
public class KafkaRegisterListenerException extends RuntimeException {
    /**
     * 构造函数
     * @param message 异常信息
     */
    public KafkaRegisterListenerException(String message) {
        super(message);
    }
}
