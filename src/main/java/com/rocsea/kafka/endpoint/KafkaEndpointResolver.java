// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.endpoint;

import com.rocsea.kafka.endpoint.model.TopicEndpoint;

import java.util.List;

/**
 * Topic 消息端点解析器。
 *
 * <p>宿主应用可以提供同类型 Bean 覆盖默认 HTTP 实现，用于专有网络、鉴权或测试场景。</p>
 */
public interface KafkaEndpointResolver {
    List<TopicEndpoint> resolve(List<String> topics);
}
