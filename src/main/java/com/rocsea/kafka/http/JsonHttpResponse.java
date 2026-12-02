// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.http;

/** JDK HTTP 调用完成后的状态和响应体快照。 */
public class JsonHttpResponse {

    private final int statusCode;
    private final byte[] body;

    public JsonHttpResponse(int statusCode, byte[] body) {
        this.statusCode = statusCode;
        this.body = body == null ? new byte[0] : body;
    }

    public int getStatusCode() {
        return statusCode;
    }

    public byte[] getBody() {
        return body;
    }

    public boolean isSuccessful() {
        return statusCode >= 200 && statusCode < 300;
    }
}
