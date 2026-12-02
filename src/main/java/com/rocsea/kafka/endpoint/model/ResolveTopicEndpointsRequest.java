// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.endpoint.model;

import java.util.ArrayList;
import java.util.List;

/** 端点解析服务 批量解析请求。 */
public class ResolveTopicEndpointsRequest {
    private List<String> topics = new ArrayList<>();

    public ResolveTopicEndpointsRequest() { }

    public ResolveTopicEndpointsRequest(List<String> topics) {
        this.topics = new ArrayList<>(topics);
    }

    public List<String> getTopics() { return new ArrayList<>(topics); }
    public void setTopics(List<String> topics) {
        this.topics = topics == null ? new ArrayList<>() : new ArrayList<>(topics);
    }
}
