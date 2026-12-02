// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.exception;

/**
 * 未识别的消息监听器异常
 *
 * @author Yinpenghai
 */
public class UnrecognizedMessageListenerException extends RuntimeException {
    /**
     * 构造函数
     * @param message 错误信息
     */
    public UnrecognizedMessageListenerException(String message) {
        super(message);
    }
}
