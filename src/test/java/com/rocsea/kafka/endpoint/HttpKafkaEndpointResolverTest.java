// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.endpoint;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rocsea.kafka.endpoint.model.TopicEndpoint;
import com.rocsea.kafka.http.JdkJsonHttpClient;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HttpKafkaEndpointResolverTest {
    private HttpServer server;
    private RocseaKafkaEndpointResolverProperties properties;

    @BeforeEach
    void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress(0), 0);
        properties = new RocseaKafkaEndpointResolverProperties();
        properties.setMaxAttempts(1);
        properties.setConnectTimeoutMs(300);
        properties.setReadTimeoutMs(300);
    }

    @AfterEach
    void tearDown() {
        server.stop(0);
    }

    @Test
    void shouldSendBatchRequestAndPreserveRequestedOrder() {
        server.createContext("/resolve", exchange -> respond(exchange, 200,
                "{\"code\":0,\"success\":true,\"data\":["
                        + "{\"topic\":\"datasync_plus-b\",\"endpointAddress\":\"b:9092\"},"
                        + "{\"topic\":\"datasync_plus-a\",\"endpointAddress\":\"a:9092\"}]}"));
        server.start();

        List<TopicEndpoint> result = resolver().resolve(Arrays.asList("datasync_plus-a", "datasync_plus-b"));

        assertEquals("datasync_plus-a", result.get(0).getTopic());
        assertEquals("datasync_plus-b", result.get(1).getTopic());
    }

    @Test
    void shouldReportBusinessAndHttpFailuresWithContext() {
        server.createContext("/resolve", exchange -> respond(exchange, 200,
                "{\"code\":-1,\"success\":false,\"errorMessage\":\"未匹配到同步表\"}"));
        server.start();
        KafkaEndpointResolutionException business = assertThrows(KafkaEndpointResolutionException.class,
                () -> resolver().resolve(Arrays.asList("datasync_plus-missing")));
        assertTrue(business.getMessage().contains("datasync_plus-missing"));
        assertTrue(business.getCause().getMessage().contains("未匹配到同步表"));
    }

    @Test
    void shouldRejectInvalidResponse() {
        server.createContext("/resolve", exchange -> respond(exchange, 200,
                "{\"code\":0,\"success\":true,\"data\":[]}"));
        server.start();
        assertThrows(KafkaEndpointResolutionException.class,
                () -> resolver().resolve(Arrays.asList("datasync_plus-a")));
    }

    @Test
    void shouldReportNonSuccessStatus() {
        server.createContext("/resolve", exchange -> respond(exchange, 503, "unavailable"));
        server.start();
        KafkaEndpointResolutionException error = assertThrows(KafkaEndpointResolutionException.class,
                () -> resolver().resolve(Arrays.asList("datasync_plus-a")));
        assertTrue(error.getCause().getMessage().contains("503"));
    }

    @Test
    void shouldReportReadTimeout() {
        properties.setReadTimeoutMs(30);
        server.createContext("/resolve", exchange -> {
            try {
                Thread.sleep(150L);
                respond(exchange, 200, "{\"success\":true,\"data\":[]}");
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        });
        server.start();
        assertThrows(KafkaEndpointResolutionException.class,
                () -> resolver().resolve(Arrays.asList("datasync_plus-a")));
    }

    @Test
    void shouldReportConnectionFailure() {
        server.start();
        HttpKafkaEndpointResolver resolver = resolver();
        server.stop(0);
        assertThrows(KafkaEndpointResolutionException.class,
                () -> resolver.resolve(Arrays.asList("datasync_plus-a")));
    }

    private HttpKafkaEndpointResolver resolver() {
        String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/resolve";
        return new HttpKafkaEndpointResolver(url, properties, new JdkJsonHttpClient(new ObjectMapper()));
    }

    private void respond(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream output = exchange.getResponseBody()) {
            output.write(bytes);
        }
    }
}
