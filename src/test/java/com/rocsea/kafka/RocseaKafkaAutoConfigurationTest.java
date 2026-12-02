// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka;

import com.rocsea.kafka.config.RocseaConsumerFactoryProvider;
import com.rocsea.kafka.endpoint.RocseaKafkaEndpointResolverProperties;
import com.rocsea.kafka.endpoint.KafkaEndpointResolver;
import com.rocsea.kafka.metadata.RocseaKafkaMetadataRegistryProperties;
import com.rocsea.kafka.metadata.MetadataRegistryClient;
import com.rocsea.kafka.processor.RocseaKafkaListenerProcessor;
import com.rocsea.kafka.processor.RocseaKafkaListenerRegistrar;
import com.rocsea.kafka.processor.strategy.EndpointResolvedKafkaListenerRegistrationSupport;
import com.rocsea.kafka.processor.strategy.GlobalBootstrapKafkaListenerRegistrationStrategy;
import com.rocsea.kafka.processor.strategy.RocseaKafkaListenerRegistrationStrategy;
import com.rocsea.kafka.processor.strategy.RemoteEndpointKafkaListenerRegistrationStrategy;
import com.rocsea.kafka.processor.strategy.TuningKafkaListenerRegistrationStrategy;
import com.rocsea.kafka.util.DynamicKafkaListenerRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;

class RocseaKafkaAutoConfigurationTest {
    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(RocseaKafkaAutoConfiguration.class));

    @Test
    void shouldInitializeWithoutGlobalBootstrapServers() {
        contextRunner.run(context -> {
            assertThat(context).hasSingleBean(RocseaConsumerFactoryProvider.class);
            assertThat(context).hasSingleBean(KafkaEndpointResolver.class);
            assertThat(context).hasSingleBean(RocseaKafkaInfrastructureConfiguration.class);
            assertThat(context).hasSingleBean(RocseaKafkaAnnotationListenerConfiguration.class);
            assertThat(context).hasSingleBean(RocseaKafkaDynamicListenerConfiguration.class);
            assertThat(context).hasSingleBean(RocseaKafkaListenerRegistrar.class);
            assertThat(context).hasSingleBean(RocseaKafkaListenerProcessor.class);
            assertThat(context).hasSingleBean(DynamicKafkaListenerRegistry.class);
        });
    }

    @Test
    void shouldAllowHostToOverrideResolver() {
        contextRunner.withBean(KafkaEndpointResolver.class, () -> topics -> java.util.Collections.emptyList())
                .run(context -> assertThat(context).hasSingleBean(KafkaEndpointResolver.class));
    }

    @Test
    void shouldManageDedicatedMetadataRegistryExecutor() {
        contextRunner.withPropertyValues("rocsea.kafka.metadata-registry.enabled=true")
                .run(context -> {
                    ThreadPoolTaskExecutor executor = context.getBean("rocseaKafkaMetadataRegistryExecutor",
                            ThreadPoolTaskExecutor.class);
                    assertThat(executor.getCorePoolSize()).isEqualTo(1);
                    assertThat(executor.getMaxPoolSize()).isEqualTo(1);
                    assertThat(executor.getThreadPoolExecutor().getQueue().remainingCapacity()).isEqualTo(100);
                });
    }

    @Test
    void shouldAllowHostToOverrideMetadataRegistryClient() {
        contextRunner.withPropertyValues("rocsea.kafka.metadata-registry.enabled=true")
                .withBean(MetadataRegistryClient.class, () -> request -> { })
                .run(context -> assertThat(context).hasSingleBean(MetadataRegistryClient.class));
    }

    @Test
    void shouldAssembleDefaultAndHostRegistrationStrategies() {
        contextRunner.withBean(HostRegistrationStrategy.class, HostRegistrationStrategy::new)
                .run(context -> {
                    assertThat(context).hasSingleBean(TuningKafkaListenerRegistrationStrategy.class);
                    assertThat(context).hasSingleBean(RemoteEndpointKafkaListenerRegistrationStrategy.class);
                    assertThat(context).hasSingleBean(GlobalBootstrapKafkaListenerRegistrationStrategy.class);
                    assertThat(context.getBeansOfType(RocseaKafkaListenerRegistrationStrategy.class)).hasSize(4);
                });
    }

    @Test
    void shouldBindIndependentServiceBaseUrlsFromExternalConfiguration() {
        String resolverBaseUrl = "https://core.example/custom-core";
        String registryBaseUrl = "https://extension.example/custom-extension";

        contextRunner.withPropertyValues(
                        "rocsea.kafka.endpoint-resolver.base-url=" + resolverBaseUrl,
                        "rocsea.kafka.metadata-registry.base-url=" + registryBaseUrl)
                .run(context -> {
                    assertThat(context.getBean(RocseaKafkaEndpointResolverProperties.class).getUrl())
                            .isEqualTo(resolverBaseUrl + "/internal/sync/tables/kafka-endpoints/resolve");
                    assertThat(context.getBean(RocseaKafkaMetadataRegistryProperties.class).getUrl())
                            .isEqualTo(registryBaseUrl + "/internal/kafka/offset/config");
                });
    }

    @Test
    void shouldShareDisabledFailFastPolicyAcrossRegistrationEntrypoints() {
        contextRunner.withPropertyValues("rocsea.kafka.endpoint-resolver.fail-fast=false")
                .run(context -> {
                    RocseaKafkaEndpointResolverProperties properties =
                            context.getBean(RocseaKafkaEndpointResolverProperties.class);
                    EndpointResolvedKafkaListenerRegistrationSupport annotationSupport =
                            context.getBean(EndpointResolvedKafkaListenerRegistrationSupport.class);
                    DynamicKafkaListenerRegistry dynamicRegistry =
                            context.getBean(DynamicKafkaListenerRegistry.class);

                    assertThat(properties.isFailFast()).isFalse();
                    assertThat(ReflectionTestUtils.getField(annotationSupport, "properties"))
                            .isSameAs(properties);
                    assertThat(ReflectionTestUtils.getField(dynamicRegistry, "endpointResolverProperties"))
                            .isSameAs(properties);
                });
    }

    private static class HostRegistrationStrategy implements RocseaKafkaListenerRegistrationStrategy {
        @Override
        public boolean supports(com.rocsea.kafka.processor.RocseaKafkaListenerRegistration registration) {
            return false;
        }

        @Override
        public void register(org.springframework.context.ApplicationContext applicationContext,
                             com.rocsea.kafka.processor.RocseaKafkaListenerRegistration registration,
                             com.rocsea.kafka.processor.RocseaKafkaListenerRegistrar registrar) {
            throw new UnsupportedOperationException("测试策略不参与实际注册");
        }
    }
}
