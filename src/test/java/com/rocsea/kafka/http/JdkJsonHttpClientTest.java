// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.http;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JdkJsonHttpClientTest {

    private HttpServer server;
    private JdkJsonHttpClient client;

    @BeforeEach
    void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress(0), 0);
        client = new JdkJsonHttpClient(new ObjectMapper());
    }

    @AfterEach
    void tearDown() {
        server.stop(0);
    }

    @Test
    void shouldEncodeRequestAsJsonAndReadSuccessfulResponse() throws Exception {
        server.createContext("/post", exchange -> {
            String body = readRequestBody(exchange);
            assertTrue(body.contains("\\n"));
            respond(exchange, 200, "{\"accepted\":true}");
        });
        server.start();

        JsonHttpResponse response = client.post(url("/post"),
                Collections.singletonMap("topic", "table\nname"), 1000, 1000);

        assertTrue(response.isSuccessful());
        Map<?, ?> body = client.readValue(response, Map.class);
        assertEquals(Boolean.TRUE, body.get("accepted"));
    }

    @Test
    void shouldExposeNonSuccessfulStatusAndResponseBody() throws Exception {
        server.createContext("/failure", exchange -> respond(exchange, 503, "{\"message\":\"unavailable\"}"));
        server.start();

        JsonHttpResponse response = client.post(url("/failure"), Collections.emptyMap(), 1000, 1000);

        assertEquals(503, response.getStatusCode());
        assertEquals("{\"message\":\"unavailable\"}", new String(response.getBody(), StandardCharsets.UTF_8));
    }

    private String url(String path) {
        return "http://127.0.0.1:" + server.getAddress().getPort() + path;
    }

    private String readRequestBody(HttpExchange exchange) throws IOException {
        byte[] buffer = new byte[1024];
        int length = exchange.getRequestBody().read(buffer);
        return length < 0 ? "" : new String(buffer, 0, length, StandardCharsets.UTF_8);
    }

    private void respond(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }
}
