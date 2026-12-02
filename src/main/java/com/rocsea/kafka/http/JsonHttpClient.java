// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.http;

import java.io.IOException;

/**
 * starter 内部服务调用使用的 JSON HTTP 抽象。
 *
 * <p>该接口只处理连接、请求编码和响应资源释放，不替业务定义成功标准。端点解析需要将非 2xx
 * 视为启动失败，元数据登记则只记录告警；将状态码原样返回可避免基础设施层错误改变不同业务链路的降级策略。</p>
 */
public interface JsonHttpClient {

    JsonHttpResponse post(String url, Object requestBody, int connectTimeoutMs, int readTimeoutMs) throws IOException;

    <T> T readValue(JsonHttpResponse response, Class<T> valueType) throws IOException;
}
