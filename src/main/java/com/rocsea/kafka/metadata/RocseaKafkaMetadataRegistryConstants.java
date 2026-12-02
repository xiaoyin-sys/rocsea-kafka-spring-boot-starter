// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.metadata;

/** HTTP 接口路径和服务地址拼接。 */
public final class RocseaKafkaMetadataRegistryConstants {

    public static final String INTERNAL_PATH = "/internal/kafka/offset/config";

    private RocseaKafkaMetadataRegistryConstants() {
    }

    public static String buildRegistryUrl(String baseUrl) {
        String serviceUrl = trimTrailingSlash(baseUrl);
        return serviceUrl.isEmpty() ? null : serviceUrl + INTERNAL_PATH;
    }

    private static String trimTrailingSlash(String value) {
        String s = value == null ? "" : value.trim();
        while (s.endsWith("/")) {
            s = s.substring(0, s.length() - 1);
        }
        return s;
    }
}
