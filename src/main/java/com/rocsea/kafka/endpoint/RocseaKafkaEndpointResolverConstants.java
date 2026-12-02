// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.endpoint;

/** HTTP 接口路径和服务地址拼接。 */
public final class RocseaKafkaEndpointResolverConstants {

    public static final String INTERNAL_PATH = "/internal/sync/tables/kafka-endpoints/resolve";

    private RocseaKafkaEndpointResolverConstants() {
    }

    public static String buildResolverUrl(String baseUrl) {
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
