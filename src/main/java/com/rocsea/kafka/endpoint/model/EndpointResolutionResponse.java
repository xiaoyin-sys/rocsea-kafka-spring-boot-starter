// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.endpoint.model;

import java.util.List;

/** 端点解析服务 通用响应包装。 */
public class EndpointResolutionResponse {
    private Integer code;
    private Boolean success;
    private String errorMessage;
    private List<TopicEndpoint> data;

    public Integer getCode() { return code; }
    public void setCode(Integer code) { this.code = code; }
    public Boolean getSuccess() { return success; }
    public void setSuccess(Boolean success) { this.success = success; }
    public String getErrorMessage() { return errorMessage; }
    public void setErrorMessage(String errorMessage) { this.errorMessage = errorMessage; }
    public List<TopicEndpoint> getData() { return data; }
    public void setData(List<TopicEndpoint> data) { this.data = data; }
}
