// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.http;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;

/**
 * 基于 JDK 8 {@link HttpURLConnection} 的 JSON 客户端。
 *
 * <p>内部服务调用必须在成功和失败状态下都关闭响应流；否则频繁的监听启动或元数据上报会耗尽 HTTP 连接。
 * 非 2xx 响应仍会返回给调用方，由业务链路决定是否重试、抛错或仅记录日志。</p>
 */
public class JdkJsonHttpClient implements JsonHttpClient {

    private final ObjectMapper objectMapper;

    public JdkJsonHttpClient(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Override
    public JsonHttpResponse post(String url, Object requestBody, int connectTimeoutMs, int readTimeoutMs) throws IOException {
        HttpURLConnection connection = null;
        try {
            byte[] requestBytes = objectMapper.writeValueAsBytes(requestBody);
            connection = (HttpURLConnection) new URL(url).openConnection();
            connection.setRequestMethod("POST");
            connection.setConnectTimeout(connectTimeoutMs);
            connection.setReadTimeout(readTimeoutMs);
            connection.setDoOutput(true);
            connection.setRequestProperty("Content-Type", "application/json; charset=UTF-8");
            connection.setFixedLengthStreamingMode(requestBytes.length);
            try (OutputStream output = connection.getOutputStream()) {
                output.write(requestBytes);
            }

            int status = connection.getResponseCode();
            InputStream responseStream = status >= 200 && status < 300
                    ? connection.getInputStream() : connection.getErrorStream();
            return new JsonHttpResponse(status, readFully(responseStream));
        } finally {
            if (connection != null) {
                connection.disconnect();
            }
        }
    }

    @Override
    public <T> T readValue(JsonHttpResponse response, Class<T> valueType) throws IOException {
        return objectMapper.readValue(response.getBody(), valueType);
    }

    private byte[] readFully(InputStream input) throws IOException {
        if (input == null) {
            return new byte[0];
        }
        try (InputStream stream = input; ByteArrayOutputStream output = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[1024];
            int length;
            while ((length = stream.read(buffer)) != -1) {
                output.write(buffer, 0, length);
            }
            return output.toByteArray();
        }
    }
}
