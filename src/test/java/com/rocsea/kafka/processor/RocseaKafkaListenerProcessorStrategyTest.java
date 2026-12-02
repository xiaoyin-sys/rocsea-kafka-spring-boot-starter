// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.processor;

import com.rocsea.kafka.endpoint.model.TopicEndpoint;
import com.rocsea.kafka.processor.strategy.GlobalBootstrapKafkaListenerRegistrationStrategy;
import com.rocsea.kafka.processor.strategy.EndpointResolvedKafkaListenerRegistrationSupport;
import com.rocsea.kafka.processor.strategy.RocseaKafkaListenerRegistrationStrategy;
import com.rocsea.kafka.processor.strategy.RemoteEndpointKafkaListenerRegistrationStrategy;
import com.rocsea.kafka.processor.strategy.TuningKafkaListenerRegistrationStrategy;
import org.junit.jupiter.api.Test;
import org.springframework.context.ApplicationContext;
import org.springframework.core.Ordered;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.mockito.Mockito.mock;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RocseaKafkaListenerProcessorStrategyTest {

    @Test
    void shouldApplyEndpointSelectionPriority() {
        EndpointResolvedKafkaListenerRegistrationSupport endpointRegistrationSupport =
                new EndpointResolvedKafkaListenerRegistrationSupport(
                        mock(com.rocsea.kafka.endpoint.KafkaEndpointResolver.class));
        TuningKafkaListenerRegistrationStrategy tuningStrategy =
                new TuningKafkaListenerRegistrationStrategy(endpointRegistrationSupport);
        RemoteEndpointKafkaListenerRegistrationStrategy remoteStrategy =
                new RemoteEndpointKafkaListenerRegistrationStrategy(endpointRegistrationSupport);

        assertTrue(tuningStrategy.supports(registration("tuning", "datasync_plus-")));
        assertFalse(remoteStrategy.supports(registration("tuning", "datasync_plus-")));
        assertTrue(remoteStrategy.supports(registration("", "datasync_plus-")));
        assertFalse(remoteStrategy.supports(registration("", "")));
        assertFalse(remoteStrategy.supports(registration("", "custom-")));
    }

    @Test
    void shouldGroupSameEndpointAndSplitDifferentEndpoints() {
        Map<String, List<String>> grouped = RocseaKafkaListenerRegistrar.groupTopicsByAddress(Arrays.asList(
                endpoint("datasync_plus-a", "broker-a:9092"),
                endpoint("datasync_plus-b", "broker-a:9092"),
                endpoint("datasync_plus-c", "broker-b:9092")));

        assertEquals(2, grouped.size());
        assertEquals(Arrays.asList("datasync_plus-a", "datasync_plus-b"), grouped.get("broker-a:9092"));
        assertEquals(Arrays.asList("datasync_plus-c"), grouped.get("broker-b:9092"));
    }

    @Test
    void shouldSortStrategiesBeforeSelectingFirstSupportedStrategy() {
        AtomicBoolean customInvoked = new AtomicBoolean();
        RocseaKafkaListenerRegistrationStrategy customStrategy = new OrderedTestStrategy(150, customInvoked);
        RocseaKafkaListenerRegistrar registrar = new RocseaKafkaListenerRegistrar(
                mock(com.rocsea.kafka.config.RocseaConsumerFactoryProvider.class),
                null,
                () -> Arrays.asList(new GlobalBootstrapKafkaListenerRegistrationStrategy(), customStrategy));

        registrar.register(mock(ApplicationContext.class), registration("", "custom-"));

        assertTrue(customInvoked.get());
    }

    @Test
    void shouldResolveStrategiesLazilyWhenRegistrationStarts() {
        AtomicBoolean supplierInvoked = new AtomicBoolean();
        AtomicBoolean strategyInvoked = new AtomicBoolean();
        RocseaKafkaListenerRegistrar registrar = new RocseaKafkaListenerRegistrar(
                mock(com.rocsea.kafka.config.RocseaConsumerFactoryProvider.class),
                null,
                () -> {
                    supplierInvoked.set(true);
                    return Arrays.asList(new OrderedTestStrategy(150, strategyInvoked));
                });

        assertFalse(supplierInvoked.get());
        registrar.register(mock(ApplicationContext.class), registration("", "custom-"));

        assertTrue(supplierInvoked.get());
        assertTrue(strategyInvoked.get());
    }

    private TopicEndpoint endpoint(String topic, String address) {
        TopicEndpoint endpoint = new TopicEndpoint();
        endpoint.setTopic(topic);
        endpoint.setEndpointAddress(address);
        return endpoint;
    }

    private RocseaKafkaListenerRegistration registration(String tuningBeanName, String watermarkName) {
        return RocseaKafkaListenerRegistration.builder()
                .bean(new Object())
                .annotation(listener(tuningBeanName))
                .beanName("bean")
                .watermarkName(watermarkName)
                .topics(new String[]{"datasync_plus-a"})
                .groupId("group")
                .consumerThreads(1)
                .consumerTuningBeanName(tuningBeanName)
                .build();
    }

    private com.rocsea.kafka.annotation.RocseaKafkaListener listener(String tuningBeanName) {
        return new com.rocsea.kafka.annotation.RocseaKafkaListener() {
            @Override public Class<? extends java.lang.annotation.Annotation> annotationType() {
                return com.rocsea.kafka.annotation.RocseaKafkaListener.class;
            }
            @Override public String[] topics() { return new String[]{"a"}; }
            @Override public String groupId() { return "group"; }
            @Override public String consumerTuningBeanName() { return tuningBeanName; }
            @Override public int consumerThreads() { return 1; }
            @Override public String watermarkName() { return "datasync_plus-"; }
        };
    }

    private static class OrderedTestStrategy implements RocseaKafkaListenerRegistrationStrategy, Ordered {
        private final int order;
        private final AtomicBoolean invoked;

        private OrderedTestStrategy(int order, AtomicBoolean invoked) {
            this.order = order;
            this.invoked = invoked;
        }

        @Override
        public int getOrder() {
            return order;
        }

        @Override
        public boolean supports(RocseaKafkaListenerRegistration registration) {
            return true;
        }

        @Override
        public void register(ApplicationContext applicationContext,
                             RocseaKafkaListenerRegistration registration,
                             RocseaKafkaListenerRegistrar registrar) {
            invoked.set(true);
        }
    }
}
