// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.endpoint;

import com.rocsea.kafka.endpoint.model.EndpointResolutionResponse;
import com.rocsea.kafka.endpoint.model.ResolveTopicEndpointsRequest;
import com.rocsea.kafka.endpoint.model.TopicEndpoint;
import com.rocsea.kafka.http.JsonHttpClient;
import com.rocsea.kafka.http.JsonHttpResponse;
import org.springframework.util.StringUtils;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** 使用 JDK HTTP 客户端调用 端点解析服务 的默认端点解析器。 */
public class HttpKafkaEndpointResolver implements KafkaEndpointResolver {
    private final String url;
    private final RocseaKafkaEndpointResolverProperties properties;
    private final JsonHttpClient httpClient;

    public HttpKafkaEndpointResolver(String url,
                                        RocseaKafkaEndpointResolverProperties properties,
                                        JsonHttpClient httpClient) {
        this.url = url;
        this.properties = properties;
        this.httpClient = httpClient;
    }

    @Override
    public List<TopicEndpoint> resolve(List<String> topics) {
        if (topics == null || topics.isEmpty()) {
            throw new KafkaEndpointResolutionException("Topic 端点解析失败：Topic 列表为空");
        }
        if (!StringUtils.hasText(url)) {
            throw new KafkaEndpointResolutionException("Topic 请配置 rocsea.kafka.endpoint-resolver.base-url 或提供 KafkaEndpointResolver Bean，topics=" + topics);
        }
        int attempts = Math.max(1, properties.getMaxAttempts());
        Exception last = null;
        for (int attempt = 1; attempt <= attempts; attempt++) {
            try {
                return validate(topics, call(topics));
            } catch (Exception e) {
                last = e;
            }
        }
        throw new KafkaEndpointResolutionException(
                "调用 Topic 端点解析接口失败，url=" + url + "，topics=" + topics + "，尝试次数=" + attempts,
                last);
    }

    private EndpointResolutionResponse call(List<String> topics) throws Exception {
        JsonHttpResponse response = httpClient.post(url, new ResolveTopicEndpointsRequest(topics),
                properties.getConnectTimeoutMs(), properties.getReadTimeoutMs());
        if (!response.isSuccessful()) {
            throw new KafkaEndpointResolutionException("端点解析接口返回非成功状态，url=" + url
                    + "，status=" + response.getStatusCode() + "，topics=" + topics);
        }
        if (response.getBody().length == 0) {
            throw new KafkaEndpointResolutionException("端点解析接口响应为空，url=" + url + "，topics=" + topics);
        }
        return httpClient.readValue(response, EndpointResolutionResponse.class);
    }

    private List<TopicEndpoint> validate(List<String> requestedTopics, EndpointResolutionResponse response) {
        if (response == null || !Boolean.TRUE.equals(response.getSuccess())) {
            String reason = response == null ? "响应为空" : response.getErrorMessage();
            throw new KafkaEndpointResolutionException("端点解析业务失败，url=" + url + "，topics=" + requestedTopics + "，原因=" + reason);
        }
        if (response.getData() == null || response.getData().size() != requestedTopics.size()) {
            throw new KafkaEndpointResolutionException("端点解析结果数量与请求不一致，url=" + url + "，topics=" + requestedTopics);
        }
        Map<String, TopicEndpoint> byTopic = new LinkedHashMap<>();
        for (TopicEndpoint endpoint : response.getData()) {
            if (endpoint == null || !StringUtils.hasText(endpoint.getTopic()) || !StringUtils.hasText(endpoint.getEndpointAddress())) {
                throw new KafkaEndpointResolutionException("端点解析结果缺少 Topic 或 endpointAddress，url=" + url + "，topics=" + requestedTopics);
            }
            if (byTopic.put(endpoint.getTopic(), endpoint) != null) {
                throw new KafkaEndpointResolutionException("端点解析结果包含重复 Topic，url=" + url + "，topic=" + endpoint.getTopic());
            }
        }
        List<TopicEndpoint> ordered = new ArrayList<>();
        for (String topic : requestedTopics) {
            TopicEndpoint endpoint = byTopic.get(topic);
            if (endpoint == null) {
                throw new KafkaEndpointResolutionException("端点解析结果缺少请求 Topic，url=" + url + "，topic=" + topic);
            }
            ordered.add(endpoint);
        }
        return ordered;
    }
}
