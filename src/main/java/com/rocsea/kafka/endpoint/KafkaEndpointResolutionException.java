// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.endpoint;

/** Topic 端点远程解析失败。 */
public class KafkaEndpointResolutionException extends RuntimeException {
    public KafkaEndpointResolutionException(String message) { super(message); }
    public KafkaEndpointResolutionException(String message, Throwable cause) { super(message, cause); }
}
