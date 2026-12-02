// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.util;

import com.rocsea.kafka.config.RocseaConsumerFactoryProvider;
import com.rocsea.kafka.endpoint.RocseaKafkaEndpointResolverProperties;
import com.rocsea.kafka.endpoint.KafkaEndpointResolutionException;
import com.rocsea.kafka.endpoint.KafkaEndpointResolver;
import com.rocsea.kafka.endpoint.model.TopicEndpoint;
import com.rocsea.kafka.exception.KafkaRegisterListenerException;
import com.rocsea.kafka.handler.RocseaKafkaOffsetSkipHandler;
import com.rocsea.kafka.metadata.RocseaKafkaMetadataRegistryRegistrar;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;

import java.util.Collections;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(OutputCaptureExtension.class)
class DynamicKafkaListenerRegistryTest {

    @Test
    void shouldResolveRegisterRejectDuplicateAndRemove() {
        RocseaConsumerFactoryProvider provider = mock(RocseaConsumerFactoryProvider.class);
        @SuppressWarnings("unchecked")
        ConsumerFactory<Object, Object> factory = mock(ConsumerFactory.class);
        when(provider.getConsumerFactory("broker:9092")).thenReturn(factory);
        when(provider.resolveInstanceKey(factory)).thenReturn("broker");
        KafkaEndpointResolver resolver = topics -> Collections.singletonList(endpoint(topics.get(0), "broker:9092"));
        AtomicBoolean started = new AtomicBoolean();
        AtomicBoolean stopped = new AtomicBoolean();

        DynamicKafkaListenerRegistry registry = testRegistry(provider, resolver, started, stopped);

        registry.registerKafkaListener("db_table", "group", messages -> { });
        assertTrue(started.get());
        verify(provider).getConsumerFactory("broker:9092");
        assertThrows(KafkaRegisterListenerException.class,
                () -> registry.registerKafkaListener("db_table", "group", messages -> { }));
        registry.removeKafkaListener("db_table", "group");
        assertTrue(stopped.get());
    }

    @Test
    void shouldNotCreateContainerWhenResolutionFails() {
        KafkaEndpointResolver resolver = topics -> {
            throw new KafkaEndpointResolutionException("端点解析服务 unavailable");
        };
        AtomicBoolean created = new AtomicBoolean();
        DynamicKafkaListenerRegistry registry = new DynamicKafkaListenerRegistry(
                mock(RocseaConsumerFactoryProvider.class), mock(RocseaKafkaOffsetSkipHandler.class), null, resolver) {
            @Override
            protected ConcurrentMessageListenerContainer<Object, Object> createContainer(
                    ConsumerFactory<Object, Object> consumerFactory, ContainerProperties properties) {
                created.set(true);
                return super.createContainer(consumerFactory, properties);
            }
        };

        assertThrows(KafkaRegisterListenerException.class,
                () -> registry.registerKafkaListener("db_table", "group", messages -> { }));
        assertFalse(created.get());
    }

    @Test
    void disabledFailFastShouldSkipWithoutSideEffectsAndAllowRetry(CapturedOutput output) {
        RocseaConsumerFactoryProvider provider = mock(RocseaConsumerFactoryProvider.class);
        @SuppressWarnings("unchecked")
        ConsumerFactory<Object, Object> factory = mock(ConsumerFactory.class);
        when(provider.getConsumerFactory("broker:9092")).thenReturn(factory);
        when(provider.resolveInstanceKey(factory)).thenReturn("broker");
        AtomicInteger attempts = new AtomicInteger();
        KafkaEndpointResolver resolver = topics -> {
            if (attempts.getAndIncrement() == 0) {
                throw new KafkaEndpointResolutionException("端点解析服务 unavailable");
            }
            return Collections.singletonList(endpoint(topics.get(0), "broker:9092"));
        };
        RocseaKafkaMetadataRegistryRegistrar metadataRegistrar =
                mock(RocseaKafkaMetadataRegistryRegistrar.class);
        AtomicInteger started = new AtomicInteger();
        DynamicKafkaListenerRegistry registry = new DynamicKafkaListenerRegistry(
                provider, mock(RocseaKafkaOffsetSkipHandler.class), metadataRegistrar, resolver,
                disabledFailFastProperties()) {
            @Override
            protected void startContainer(ConcurrentMessageListenerContainer<Object, Object> container) {
                started.incrementAndGet();
            }
        };

        registry.registerKafkaListener("db_table", "group", messages -> { });

        assertEquals(0, started.get());
        verifyNoInteractions(metadataRegistrar);
        assertThrows(KafkaRegisterListenerException.class,
                () -> registry.removeKafkaListener("db_table", "group"));
        registry.registerKafkaListener("db_table", "group", messages -> { });

        assertEquals(2, attempts.get());
        assertEquals(1, started.get());
        verify(provider).getConsumerFactory("broker:9092");
        assertTrue(output.getOut().contains("已跳过监听器注册"));
        assertTrue(output.getOut().contains("datasync_plus-db_table"));
        assertTrue(output.getOut().contains("groupId=group"));
        assertTrue(output.getOut().contains("KafkaEndpointResolutionException"));
    }

    @Test
    void disabledFailFastShouldNotHideInputDuplicateOrMissingResolverErrors() {
        DynamicKafkaListenerRegistry missingResolver = new DynamicKafkaListenerRegistry(
                mock(RocseaConsumerFactoryProvider.class), mock(RocseaKafkaOffsetSkipHandler.class),
                null, null, disabledFailFastProperties());

        assertThrows(KafkaRegisterListenerException.class,
                () -> missingResolver.registerKafkaListener("", "group", messages -> { }));
        assertThrows(KafkaRegisterListenerException.class,
                () -> missingResolver.registerKafkaListener("topic", "", messages -> { }));
        assertThrows(KafkaRegisterListenerException.class,
                () -> missingResolver.registerKafkaListener("topic", "group", messages -> { }));

        RocseaConsumerFactoryProvider provider = mock(RocseaConsumerFactoryProvider.class);
        @SuppressWarnings("unchecked")
        ConsumerFactory<Object, Object> factory = mock(ConsumerFactory.class);
        when(provider.getConsumerFactory("broker:9092")).thenReturn(factory);
        when(provider.resolveInstanceKey(factory)).thenReturn("broker");
        DynamicKafkaListenerRegistry registered = testRegistry(
                provider,
                topics -> Collections.singletonList(endpoint(topics.get(0), "broker:9092")),
                new AtomicBoolean(), new AtomicBoolean());
        registered.registerKafkaListener("topic", "group", messages -> { });

        assertThrows(KafkaRegisterListenerException.class,
                () -> registered.registerKafkaListener("topic", "group", messages -> { }));
    }

    @Test
    void disabledFailFastShouldNotHideFactoryOrContainerStartErrors() {
        RocseaConsumerFactoryProvider failedProvider = mock(RocseaConsumerFactoryProvider.class);
        when(failedProvider.getConsumerFactory("broker:9092"))
                .thenThrow(new IllegalStateException("factory failed"));
        KafkaEndpointResolver resolver =
                topics -> Collections.singletonList(endpoint(topics.get(0), "broker:9092"));
        DynamicKafkaListenerRegistry factoryFailure = new DynamicKafkaListenerRegistry(
                failedProvider, mock(RocseaKafkaOffsetSkipHandler.class), null, resolver,
                disabledFailFastProperties());

        assertThrows(IllegalStateException.class,
                () -> factoryFailure.registerKafkaListener("topic", "group", messages -> { }));

        RocseaConsumerFactoryProvider provider = mock(RocseaConsumerFactoryProvider.class);
        @SuppressWarnings("unchecked")
        ConsumerFactory<Object, Object> factory = mock(ConsumerFactory.class);
        when(provider.getConsumerFactory("broker:9092")).thenReturn(factory);
        when(provider.resolveInstanceKey(factory)).thenReturn("broker");
        @SuppressWarnings("unchecked")
        ConcurrentMessageListenerContainer<Object, Object> container =
                mock(ConcurrentMessageListenerContainer.class);
        DynamicKafkaListenerRegistry startFailure = new DynamicKafkaListenerRegistry(
                provider, mock(RocseaKafkaOffsetSkipHandler.class), null, resolver,
                disabledFailFastProperties()) {
            @Override
            protected ConcurrentMessageListenerContainer<Object, Object> createContainer(
                    ConsumerFactory<Object, Object> consumerFactory, ContainerProperties properties) {
                return container;
            }

            @Override
            protected void startContainer(ConcurrentMessageListenerContainer<Object, Object> ignored) {
                throw new IllegalStateException("container start failed");
            }
        };

        assertThrows(IllegalStateException.class,
                () -> startFailure.registerKafkaListener("topic", "group", messages -> { }));
    }

    private DynamicKafkaListenerRegistry testRegistry(RocseaConsumerFactoryProvider provider,
                                                       KafkaEndpointResolver resolver,
                                                       AtomicBoolean started,
                                                       AtomicBoolean stopped) {
        return new DynamicKafkaListenerRegistry(
                provider, mock(RocseaKafkaOffsetSkipHandler.class), null, resolver,
                disabledFailFastProperties()) {
            @Override
            protected void startContainer(ConcurrentMessageListenerContainer<Object, Object> container) {
                started.set(true);
            }

            @Override
            protected void stopContainer(ConcurrentMessageListenerContainer<Object, Object> container) {
                stopped.set(true);
            }
        };
    }

    private RocseaKafkaEndpointResolverProperties disabledFailFastProperties() {
        RocseaKafkaEndpointResolverProperties properties = new RocseaKafkaEndpointResolverProperties();
        properties.setFailFast(false);
        return properties;
    }

    private TopicEndpoint endpoint(String topic, String address) {
        TopicEndpoint endpoint = new TopicEndpoint();
        endpoint.setTopic(topic);
        endpoint.setEndpointAddress(address);
        return endpoint;
    }
}
