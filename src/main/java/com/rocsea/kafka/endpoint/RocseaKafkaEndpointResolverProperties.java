// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.endpoint;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** 端点解析服务 Topic 端点解析客户端配置。 */
@ConfigurationProperties(prefix = "rocsea.kafka.endpoint-resolver")
public class RocseaKafkaEndpointResolverProperties {
    /**
     * 端点解析服务的地址前缀。内部解析接口路径固定由 starter 维护，宿主应用只允许覆盖服务入口，
     * 防止不同应用各自配置完整路径后出现接口契约不一致。
     */
    private String baseUrl;
    /** 建立连接超时，单位毫秒。 */
    private int connectTimeoutMs = 1500;
    /** 读取响应超时，单位毫秒。 */
    private int readTimeoutMs = 2500;
    /** 包含首次请求在内的最大尝试次数。 */
    private int maxAttempts = 2;
    /**
     * 端点解析失败时是否阻止当前注册流程继续。
     *
     * <p>默认快速失败以保持历史启动语义；关闭后只跳过无法确定真实 Kafka 集群的监听器，
     * 不允许回退到全局地址，避免宿主虽然启动成功却误消费旧集群。</p>
     */
    private boolean failFast = true;

    public String getBaseUrl() {
        return baseUrl;
    }

    public void setBaseUrl(String baseUrl) {
        this.baseUrl = baseUrl;
    }

    public String getUrl() {
        return RocseaKafkaEndpointResolverConstants.buildResolverUrl(getBaseUrl());
    }

    public int getConnectTimeoutMs() { return connectTimeoutMs; }
    public void setConnectTimeoutMs(int connectTimeoutMs) { this.connectTimeoutMs = connectTimeoutMs; }
    public int getReadTimeoutMs() { return readTimeoutMs; }
    public void setReadTimeoutMs(int readTimeoutMs) { this.readTimeoutMs = readTimeoutMs; }
    public int getMaxAttempts() { return maxAttempts; }
    public void setMaxAttempts(int maxAttempts) { this.maxAttempts = maxAttempts; }
    public boolean isFailFast() { return failFast; }
    public void setFailFast(boolean failFast) { this.failFast = failFast; }
}
