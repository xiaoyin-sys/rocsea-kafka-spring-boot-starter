// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.processor;

import com.rocsea.kafka.annotation.RocseaKafkaListener;
import com.rocsea.kafka.config.RocseaConsumerFactoryProvider;
import com.rocsea.kafka.config.RocseaKafkaConsumerTuning;
import com.rocsea.kafka.endpoint.RocseaKafkaEndpointResolverProperties;
import com.rocsea.kafka.endpoint.KafkaEndpointResolutionException;
import com.rocsea.kafka.endpoint.KafkaEndpointResolver;
import com.rocsea.kafka.endpoint.model.TopicEndpoint;
import com.rocsea.kafka.handler.RocseaKafkaOffsetSkipHandler;
import com.rocsea.kafka.listener.RocseaBatchOrderlyListener;
import com.rocsea.kafka.processor.strategy.GlobalBootstrapKafkaListenerRegistrationStrategy;
import com.rocsea.kafka.processor.strategy.EndpointResolvedKafkaListenerRegistrationSupport;
import com.rocsea.kafka.processor.strategy.RemoteEndpointKafkaListenerRegistrationStrategy;
import com.rocsea.kafka.processor.strategy.TuningKafkaListenerRegistrationStrategy;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ApplicationContext;
import org.springframework.context.event.ContextRefreshedEvent;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.kafka.core.ConsumerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(OutputCaptureExtension.class)
class RocseaKafkaListenerProcessorRegistrationTest {

    @Test
    void defaultWatermarkShouldResolveAndCreateOneContainerPerEndpoint() {
        RocseaConsumerFactoryProvider provider = mock(RocseaConsumerFactoryProvider.class);
        @SuppressWarnings("unchecked") ConsumerFactory<Object, Object> a = mock(ConsumerFactory.class);
        @SuppressWarnings("unchecked") ConsumerFactory<Object, Object> b = mock(ConsumerFactory.class);
        when(provider.getConsumerFactory("a:9092")).thenReturn(a);
        when(provider.getConsumerFactory("b:9092")).thenReturn(b);
        KafkaEndpointResolver resolver = topics -> Arrays.asList(
                endpoint(topics.get(0), "a:9092"), endpoint(topics.get(1), "b:9092"));
        CapturingRegistrar registrar = registrar(provider, resolver);
        RocseaKafkaListenerProcessor processor = processor(registrar);

        processor.postProcessAfterInitialization(new DefaultListener(), "defaultListener");
        processor.onApplicationEvent(event());

        assertEquals(2, registrar.registrations.size());
        assertEquals("datasync_plus-db_a", registrar.registrations.get(0).topics[0]);
        assertEquals("datasync_plus-db_b", registrar.registrations.get(1).topics[0]);
    }

    @Test
    void tuningWithAddressAndNonDefaultWatermarksShouldNotCallResolver() {
        RocseaConsumerFactoryProvider provider = mock(RocseaConsumerFactoryProvider.class);
        @SuppressWarnings("unchecked") ConsumerFactory<Object, Object> tuningFactory = mock(ConsumerFactory.class);
        @SuppressWarnings("unchecked") ConsumerFactory<Object, Object> globalFactory = mock(ConsumerFactory.class);
        RocseaKafkaConsumerTuning tuning = new RocseaKafkaConsumerTuning();
        tuning.setBootstrapServers("tuning:9092");
        when(provider.createConsumerFactory(tuning, "tuning:9092")).thenReturn(tuningFactory);
        when(provider.getConsumerFactory()).thenReturn(globalFactory);
        KafkaEndpointResolver resolver = mock(KafkaEndpointResolver.class);
        CapturingRegistrar registrar = registrar(provider, resolver);
        RocseaKafkaListenerProcessor processor = processor(registrar);
        ApplicationContext context = context();
        when(context.getBean("customTuning", RocseaKafkaConsumerTuning.class)).thenReturn(tuning);

        processor.postProcessAfterInitialization(new TuningListener(), "tuningListener");
        processor.postProcessAfterInitialization(new EmptyWatermarkListener(), "emptyListener");
        processor.postProcessAfterInitialization(new CustomWatermarkListener(), "customListener");
        processor.onApplicationEvent(new ContextRefreshedEvent(context));

        assertEquals(3, registrar.registrations.size());
        verify(resolver, never()).resolve(org.mockito.ArgumentMatchers.anyList());
    }

    @Test
    void shouldResolveConsumerTuningBeanNamePlaceholderBeforeSelectingStrategy() {
        RocseaConsumerFactoryProvider provider = mock(RocseaConsumerFactoryProvider.class);
        RocseaKafkaConsumerTuning tuning = new RocseaKafkaConsumerTuning();
        tuning.setBootstrapServers("tuning:9092");
        @SuppressWarnings("unchecked") ConsumerFactory<Object, Object> factory = mock(ConsumerFactory.class);
        when(provider.createConsumerFactory(tuning, "tuning:9092")).thenReturn(factory);
        KafkaEndpointResolver resolver = mock(KafkaEndpointResolver.class);
        CapturingRegistrar registrar = registrar(provider, resolver);
        RocseaKafkaListenerProcessor processor = new RocseaKafkaListenerProcessor(registrar);
        processor.setEnvironment(new MockEnvironment().withProperty("rocsea.tuning.bean", "placeholderTuning"));
        ApplicationContext context = context();
        when(context.getBean("placeholderTuning", RocseaKafkaConsumerTuning.class)).thenReturn(tuning);

        processor.postProcessAfterInitialization(new PlaceholderTuningListener(), "placeholderListener");
        processor.onApplicationEvent(new ContextRefreshedEvent(context));

        assertEquals(1, registrar.registrations.size());
        verify(resolver, never()).resolve(org.mockito.ArgumentMatchers.anyList());
    }

    @Test
    void tuningWithoutAddressShouldResolveDefaultWatermarkByEndpoint() {
        RocseaConsumerFactoryProvider provider = mock(RocseaConsumerFactoryProvider.class);
        RocseaKafkaConsumerTuning tuning = new RocseaKafkaConsumerTuning();
        @SuppressWarnings("unchecked") ConsumerFactory<Object, Object> a = mock(ConsumerFactory.class);
        @SuppressWarnings("unchecked") ConsumerFactory<Object, Object> b = mock(ConsumerFactory.class);
        when(provider.createConsumerFactory(tuning, "a:9092")).thenReturn(a);
        when(provider.createConsumerFactory(tuning, "b:9092")).thenReturn(b);
        KafkaEndpointResolver resolver = topics -> Arrays.asList(
                endpoint(topics.get(0), "a:9092"), endpoint(topics.get(1), "b:9092"));
        CapturingRegistrar registrar = registrar(provider, resolver);
        RocseaKafkaListenerProcessor processor = processor(registrar);
        ApplicationContext context = context();
        when(context.getBean("defaultAddressTuning", RocseaKafkaConsumerTuning.class)).thenReturn(tuning);

        processor.postProcessAfterInitialization(new DefaultAddressTuningListener(), "tuningListener");
        processor.onApplicationEvent(new ContextRefreshedEvent(context));

        assertEquals(2, registrar.registrations.size());
        verify(provider).createConsumerFactory(tuning, "a:9092");
        verify(provider).createConsumerFactory(tuning, "b:9092");
    }

    @Test
    void tuningWithoutAddressShouldUseGlobalForNonDefaultWatermark() {
        RocseaConsumerFactoryProvider provider = mock(RocseaConsumerFactoryProvider.class);
        RocseaKafkaConsumerTuning tuning = new RocseaKafkaConsumerTuning();
        @SuppressWarnings("unchecked") ConsumerFactory<Object, Object> factory = mock(ConsumerFactory.class);
        when(provider.getGlobalBootstrapServers()).thenReturn("global:9092");
        when(provider.createConsumerFactory(tuning, "global:9092")).thenReturn(factory);
        KafkaEndpointResolver resolver = mock(KafkaEndpointResolver.class);
        CapturingRegistrar registrar = registrar(provider, resolver);
        RocseaKafkaListenerProcessor processor = processor(registrar);
        ApplicationContext context = context();
        when(context.getBean("customWatermarkTuning", RocseaKafkaConsumerTuning.class)).thenReturn(tuning);

        processor.postProcessAfterInitialization(new CustomWatermarkTuningListener(), "tuningListener");
        processor.onApplicationEvent(new ContextRefreshedEvent(context));

        assertEquals(1, registrar.registrations.size());
        verify(resolver, never()).resolve(org.mockito.ArgumentMatchers.anyList());
    }

    @Test
    void tuningWithoutAddressShouldNotFallbackToGlobalWhenDefaultWatermarkResolutionFails() {
        RocseaConsumerFactoryProvider provider = mock(RocseaConsumerFactoryProvider.class);
        RocseaKafkaConsumerTuning tuning = new RocseaKafkaConsumerTuning();
        KafkaEndpointResolver resolver = topics -> {
            throw new KafkaEndpointResolutionException("failed topic=" + topics.get(0));
        };
        CapturingRegistrar registrar = registrar(provider, resolver);
        RocseaKafkaListenerProcessor processor = processor(registrar);
        ApplicationContext context = context();
        when(context.getBean("defaultAddressTuning", RocseaKafkaConsumerTuning.class)).thenReturn(tuning);

        processor.postProcessAfterInitialization(new DefaultAddressTuningListener(), "tuningListener");

        assertThrows(IllegalStateException.class,
                () -> processor.onApplicationEvent(new ContextRefreshedEvent(context)));
        assertEquals(0, registrar.registrations.size());
        verify(provider, never()).getGlobalBootstrapServers();
    }

    @Test
    void resolutionFailureShouldNotRegisterAnyContainer() {
        KafkaEndpointResolver resolver = topics -> { throw new KafkaEndpointResolutionException("failed topic=" + topics.get(1)); };
        CapturingRegistrar registrar = registrar(mock(RocseaConsumerFactoryProvider.class), resolver);
        RocseaKafkaListenerProcessor processor = processor(registrar);
        processor.postProcessAfterInitialization(new DefaultListener(), "defaultListener");

        assertThrows(IllegalStateException.class, () -> processor.onApplicationEvent(event()));
        assertEquals(0, registrar.registrations.size());
    }

    @Test
    void disabledFailFastShouldSkipFailedListenerAndContinueWithNext(CapturedOutput output) {
        RocseaConsumerFactoryProvider provider = mock(RocseaConsumerFactoryProvider.class);
        @SuppressWarnings("unchecked") ConsumerFactory<Object, Object> a = mock(ConsumerFactory.class);
        @SuppressWarnings("unchecked") ConsumerFactory<Object, Object> b = mock(ConsumerFactory.class);
        when(provider.getConsumerFactory("a:9092")).thenReturn(a);
        when(provider.getConsumerFactory("b:9092")).thenReturn(b);
        AtomicInteger attempts = new AtomicInteger();
        KafkaEndpointResolver resolver = topics -> {
            if (attempts.getAndIncrement() == 0) {
                throw new KafkaEndpointResolutionException("端点解析服务 unavailable");
            }
            return Arrays.asList(endpoint(topics.get(0), "a:9092"), endpoint(topics.get(1), "b:9092"));
        };
        RocseaKafkaEndpointResolverProperties properties = disabledFailFastProperties();
        CapturingRegistrar registrar = new CapturingRegistrar(provider, resolver, properties);
        RocseaKafkaListenerProcessor processor = processor(registrar);
        processor.postProcessAfterInitialization(new DefaultListener(), "failedListener");
        processor.postProcessAfterInitialization(new DefaultListener(), "healthyListener");

        processor.onApplicationEvent(event());

        assertEquals(2, attempts.get());
        assertEquals(2, registrar.registrations.size());
        assertTrue(output.getOut().contains("已跳过监听器注册"));
        assertTrue(output.getOut().contains("failedListener"));
        assertTrue(output.getOut().contains("datasync_plus-db_a"));
        assertTrue(output.getOut().contains("KafkaEndpointResolutionException"));
    }

    @Test
    void disabledFailFastShouldSkipInvalidMultiTopicResultWithoutFallback() {
        RocseaConsumerFactoryProvider provider = mock(RocseaConsumerFactoryProvider.class);
        KafkaEndpointResolver resolver = topics ->
                java.util.Collections.singletonList(endpoint(topics.get(0), "a:9092"));
        CapturingRegistrar registrar =
                new CapturingRegistrar(provider, resolver, disabledFailFastProperties());
        RocseaKafkaListenerProcessor processor = processor(registrar);
        processor.postProcessAfterInitialization(new DefaultListener(), "defaultListener");

        processor.onApplicationEvent(event());

        assertEquals(0, registrar.registrations.size());
        verify(provider, never()).getConsumerFactory(anyString());
        verify(provider, never()).getGlobalBootstrapServers();
    }

    @Test
    void disabledFailFastShouldNotHideMissingResolverOrFactoryFailure() {
        CapturingRegistrar missingResolverRegistrar = new CapturingRegistrar(
                mock(RocseaConsumerFactoryProvider.class), null, disabledFailFastProperties());
        RocseaKafkaListenerProcessor missingResolverProcessor = processor(missingResolverRegistrar);
        missingResolverProcessor.postProcessAfterInitialization(new DefaultListener(), "missingResolverListener");

        assertThrows(IllegalStateException.class,
                () -> missingResolverProcessor.onApplicationEvent(event()));

        RocseaConsumerFactoryProvider provider = mock(RocseaConsumerFactoryProvider.class);
        when(provider.getConsumerFactory("a:9092"))
                .thenThrow(new IllegalArgumentException("consumer factory failed"));
        KafkaEndpointResolver resolver = topics -> Arrays.asList(
                endpoint(topics.get(0), "a:9092"), endpoint(topics.get(1), "a:9092"));
        CapturingRegistrar factoryFailureRegistrar =
                new CapturingRegistrar(provider, resolver, disabledFailFastProperties());
        RocseaKafkaListenerProcessor factoryFailureProcessor = processor(factoryFailureRegistrar);
        factoryFailureProcessor.postProcessAfterInitialization(new DefaultListener(), "factoryFailureListener");

        assertThrows(IllegalArgumentException.class,
                () -> factoryFailureProcessor.onApplicationEvent(event()));
    }

    private RocseaKafkaListenerProcessor processor(CapturingRegistrar registrar) {
        RocseaKafkaListenerProcessor processor = new RocseaKafkaListenerProcessor(registrar);
        processor.setEnvironment(new StandardEnvironment());
        return processor;
    }

    private CapturingRegistrar registrar(RocseaConsumerFactoryProvider provider, KafkaEndpointResolver resolver) {
        return new CapturingRegistrar(provider, resolver);
    }

    private ContextRefreshedEvent event() {
        return new ContextRefreshedEvent(context());
    }

    private ApplicationContext context() {
        ApplicationContext context = mock(ApplicationContext.class);
        when(context.getBean(RocseaKafkaOffsetSkipHandler.class)).thenReturn(mock(RocseaKafkaOffsetSkipHandler.class));
        return context;
    }

    private TopicEndpoint endpoint(String topic, String address) {
        TopicEndpoint endpoint = new TopicEndpoint();
        endpoint.setTopic(topic);
        endpoint.setEndpointAddress(address);
        return endpoint;
    }

    private RocseaKafkaEndpointResolverProperties disabledFailFastProperties() {
        RocseaKafkaEndpointResolverProperties properties = new RocseaKafkaEndpointResolverProperties();
        properties.setFailFast(false);
        return properties;
    }

    private static class CapturingRegistrar extends RocseaKafkaListenerRegistrar {
        private final List<Registration> registrations = new ArrayList<>();

        CapturingRegistrar(RocseaConsumerFactoryProvider provider, KafkaEndpointResolver resolver) {
            this(provider, resolver, new RocseaKafkaEndpointResolverProperties());
        }

        CapturingRegistrar(RocseaConsumerFactoryProvider provider,
                           KafkaEndpointResolver resolver,
                           RocseaKafkaEndpointResolverProperties properties) {
            super(provider, null, () -> endpointStrategies(resolver, properties));
        }

        private static List<com.rocsea.kafka.processor.strategy.RocseaKafkaListenerRegistrationStrategy>
        endpointStrategies(KafkaEndpointResolver resolver,
                           RocseaKafkaEndpointResolverProperties properties) {
            EndpointResolvedKafkaListenerRegistrationSupport endpointSupport =
                    new EndpointResolvedKafkaListenerRegistrationSupport(resolver, properties);
            return Arrays.asList(
                    new TuningKafkaListenerRegistrationStrategy(endpointSupport),
                    new RemoteEndpointKafkaListenerRegistrationStrategy(endpointSupport),
                    new GlobalBootstrapKafkaListenerRegistrationStrategy());
        }

        @Override
        protected void registerListener(Object bean, String[] topics, String groupId, int consumerThreads,
                                        ConsumerFactory<Object, Object> consumerFactory) {
            registrations.add(new Registration(topics, consumerFactory));
        }
    }

    private static class Registration {
        private final String[] topics;
        @SuppressWarnings("unused") private final ConsumerFactory<Object, Object> factory;
        Registration(String[] topics, ConsumerFactory<Object, Object> factory) {
            this.topics = topics;
            this.factory = factory;
        }
    }

    @RocseaKafkaListener(topics = {"db_a", "db_b"}, groupId = "group")
    private static class DefaultListener implements RocseaBatchOrderlyListener {
        @Override public void onMessage(List<com.rocsea.kafka.model.KafkaMessage> messages) { }
    }

    @RocseaKafkaListener(topics = "db_a", groupId = "group", consumerTuningBeanName = "customTuning")
    private static class TuningListener implements RocseaBatchOrderlyListener {
        @Override public void onMessage(List<com.rocsea.kafka.model.KafkaMessage> messages) { }
    }

    @RocseaKafkaListener(topics = "db_a", groupId = "group", consumerTuningBeanName = "${rocsea.tuning.bean}")
    private static class PlaceholderTuningListener implements RocseaBatchOrderlyListener {
        @Override public void onMessage(List<com.rocsea.kafka.model.KafkaMessage> messages) { }
    }

    @RocseaKafkaListener(topics = {"db_a", "db_b"}, groupId = "group", consumerTuningBeanName = "defaultAddressTuning")
    private static class DefaultAddressTuningListener implements RocseaBatchOrderlyListener {
        @Override public void onMessage(List<com.rocsea.kafka.model.KafkaMessage> messages) { }
    }

    @RocseaKafkaListener(topics = "raw", groupId = "group", watermarkName = "custom-",
            consumerTuningBeanName = "customWatermarkTuning")
    private static class CustomWatermarkTuningListener implements RocseaBatchOrderlyListener {
        @Override public void onMessage(List<com.rocsea.kafka.model.KafkaMessage> messages) { }
    }

    @RocseaKafkaListener(topics = "raw", groupId = "group", watermarkName = "")
    private static class EmptyWatermarkListener implements RocseaBatchOrderlyListener {
        @Override public void onMessage(List<com.rocsea.kafka.model.KafkaMessage> messages) { }
    }

    @RocseaKafkaListener(topics = "raw", groupId = "group", watermarkName = "custom-")
    private static class CustomWatermarkListener implements RocseaBatchOrderlyListener {
        @Override public void onMessage(List<com.rocsea.kafka.model.KafkaMessage> messages) { }
    }
}
