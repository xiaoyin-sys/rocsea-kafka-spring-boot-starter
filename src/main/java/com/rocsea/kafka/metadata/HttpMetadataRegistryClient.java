// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.metadata;

import com.rocsea.kafka.http.JsonHttpClient;
import com.rocsea.kafka.http.JsonHttpResponse;
import com.rocsea.kafka.model.RegistryRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 基于 JSON HTTP 传输层的默认元数据登记实现。
 *
 * <p>非 2xx 响应仅记录告警，保持元数据登记作为旁路能力的失败语义；网络异常交由调用方统一记录 Topic 上下文。</p>
 */
public class HttpMetadataRegistryClient implements MetadataRegistryClient {

    private static final Logger logger = LoggerFactory.getLogger(HttpMetadataRegistryClient.class);

    private final RocseaKafkaMetadataRegistryProperties properties;
    private final JsonHttpClient httpClient;

    public HttpMetadataRegistryClient(RocseaKafkaMetadataRegistryProperties properties,
                                      JsonHttpClient httpClient) {
        this.properties = properties;
        this.httpClient = httpClient;
    }

    @Override
    public void register(RegistryRequest request) throws Exception {
        String url = properties.getUrl();
        if (url == null) {
            throw new IllegalStateException("请配置 rocsea.kafka.metadata-registry.base-url 或提供 MetadataRegistryClient Bean");
        }
        JsonHttpResponse response = httpClient.post(url, request, 1500, 2500);
        if (!response.isSuccessful()) {
            logger.warn("metadata registry http status not ok. url={}, status={}, instanceKey={}, groupId={}, topic={}, partitions={}, appName={}",
                    url, response.getStatusCode(), request.getInstanceKey(), request.getGroupId(), request.getTopic(),
                    request.getPartitions(), request.getAppName());
            return;
        }
        logger.info("metadata registry ok. url={}, instanceKey={}, groupId={}, topic={}, partitions={}, appName={}",
                url, request.getInstanceKey(), request.getGroupId(), request.getTopic(), request.getPartitions(),
                request.getAppName());
    }
}
