// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.endpoint.model;

/** Topic 与消息端点的解析结果。 */
public class TopicEndpoint {
    private String topic;
    private Long endpointId;
    private String endpointName;
    private Integer endpointType;
    private String endpointAddress;

    public String getTopic() { return topic; }
    public void setTopic(String topic) { this.topic = topic; }
    public Long getEndpointId() { return endpointId; }
    public void setEndpointId(Long endpointId) { this.endpointId = endpointId; }
    public String getEndpointName() { return endpointName; }
    public void setEndpointName(String endpointName) { this.endpointName = endpointName; }
    public Integer getEndpointType() { return endpointType; }
    public void setEndpointType(Integer endpointType) { this.endpointType = endpointType; }
    public String getEndpointAddress() { return endpointAddress; }
    public void setEndpointAddress(String endpointAddress) { this.endpointAddress = endpointAddress; }
}
