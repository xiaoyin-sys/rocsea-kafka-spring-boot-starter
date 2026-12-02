// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka;

import com.rocsea.kafka.config.RocseaConsumerFactoryProvider;
import com.rocsea.kafka.endpoint.RocseaKafkaEndpointResolverProperties;
import com.rocsea.kafka.endpoint.KafkaEndpointResolver;
import com.rocsea.kafka.handler.RocseaKafkaOffsetSkipHandler;
import com.rocsea.kafka.metadata.RocseaKafkaMetadataRegistryRegistrar;
import com.rocsea.kafka.util.DynamicKafkaListenerRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * 动态 Kafka 监听注册配置。
 *
 * <p>动态监听与注解监听共享消费者工厂、端点解析和元数据注册基础设施，但拥有独立的注册、取消和生命周期。</p>
 */
@Configuration(proxyBeanMethods = false)
public class RocseaKafkaDynamicListenerConfiguration {

    @Bean
    public DynamicKafkaListenerRegistry dynamicKafkaListenerRegistry(
            RocseaConsumerFactoryProvider provider,
            RocseaKafkaOffsetSkipHandler offsetSkipHandler,
            ObjectProvider<RocseaKafkaMetadataRegistryRegistrar> registrarProvider,
            KafkaEndpointResolver endpointResolver,
            RocseaKafkaEndpointResolverProperties endpointResolverProperties) {
        return new DynamicKafkaListenerRegistry(provider, offsetSkipHandler,
                registrarProvider.getIfAvailable(), endpointResolver, endpointResolverProperties);
    }
}
