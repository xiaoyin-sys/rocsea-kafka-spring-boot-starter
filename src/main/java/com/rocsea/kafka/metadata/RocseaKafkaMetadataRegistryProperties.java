// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.metadata;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Kafka listener 元数据注册配置。
 *
 * <p>宿主应用可显式启用异步元数据登记。</p>
 * @author Yinpenghai
 */
@ConfigurationProperties(prefix = "rocsea.kafka.metadata-registry")
public class RocseaKafkaMetadataRegistryProperties {

    /** 是否启用元数据注册功能。默认 false。 */
    private boolean enabled;

    /**
     * 元数据登记服务的地址前缀。内部元数据注册接口路径固定由 starter 维护，
     * 宿主应用只允许按部署入口覆盖服务前缀。
     */
    private String baseUrl;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getBaseUrl() {
        return baseUrl;
    }

    public void setBaseUrl(String baseUrl) {
        this.baseUrl = baseUrl;
    }

    public String getUrl() {
        return RocseaKafkaMetadataRegistryConstants.buildRegistryUrl(getBaseUrl());
    }
}
