// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.metadata;

import com.rocsea.kafka.model.RegistryRequest;

/**
 * Kafka 元数据登记的业务客户端。
 *
 * <p>监听器登记只关心元数据是否已提交，不感知 HTTP、JSON 编解码或服务地址，
 * 以便宿主按业务语义替换登记实现。</p>
 */
public interface MetadataRegistryClient {

    void register(RegistryRequest request) throws Exception;
}
