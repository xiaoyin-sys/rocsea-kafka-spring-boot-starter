// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka;

import com.rocsea.kafka.config.RocseaConsumerFactoryProvider;
import com.rocsea.kafka.endpoint.RocseaKafkaEndpointResolverProperties;
import com.rocsea.kafka.endpoint.KafkaEndpointResolver;
import com.rocsea.kafka.metadata.RocseaKafkaMetadataRegistryRegistrar;
import com.rocsea.kafka.processor.RocseaKafkaListenerProcessor;
import com.rocsea.kafka.processor.RocseaKafkaListenerRegistrar;
import com.rocsea.kafka.processor.strategy.GlobalBootstrapKafkaListenerRegistrationStrategy;
import com.rocsea.kafka.processor.strategy.EndpointResolvedKafkaListenerRegistrationSupport;
import com.rocsea.kafka.processor.strategy.RocseaKafkaListenerRegistrationStrategy;
import com.rocsea.kafka.processor.strategy.RemoteEndpointKafkaListenerRegistrationStrategy;
import com.rocsea.kafka.processor.strategy.TuningKafkaListenerRegistrationStrategy;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.stream.Collectors;

/**
 * {@code @RocseaKafkaListener} 注解监听配置。
 *
 * <p>该模块负责策略组装、监听注册和注解扫描；新增端点选择规则时只扩展策略 Bean，
 * 不需要修改自动配置统一入口或注册器构造参数。</p>
 */
@Configuration(proxyBeanMethods = false)
public class RocseaKafkaAnnotationListenerConfiguration {

    /** 调优地址优先；未设置调优地址的默认水印仍必须解析实际端点。 */
    @Bean
    @ConditionalOnMissingBean(TuningKafkaListenerRegistrationStrategy.class)
    public TuningKafkaListenerRegistrationStrategy tuningKafkaListenerRegistrationStrategy(
            EndpointResolvedKafkaListenerRegistrationSupport endpointRegistrationSupport) {
        return new TuningKafkaListenerRegistrationStrategy(endpointRegistrationSupport);
    }

    @Bean
    @ConditionalOnMissingBean(EndpointResolvedKafkaListenerRegistrationSupport.class)
    public EndpointResolvedKafkaListenerRegistrationSupport endpointResolvedKafkaListenerRegistrationSupport(
            KafkaEndpointResolver endpointResolver,
            RocseaKafkaEndpointResolverProperties endpointResolverProperties) {
        return new EndpointResolvedKafkaListenerRegistrationSupport(endpointResolver, endpointResolverProperties);
    }

    /** 默认水印 Topic 在创建容器前必须解析真实端点，失败时禁止回退到全局地址。 */
    @Bean
    @ConditionalOnMissingBean(RemoteEndpointKafkaListenerRegistrationStrategy.class)
    public RemoteEndpointKafkaListenerRegistrationStrategy remoteEndpointKafkaListenerRegistrationStrategy(
            EndpointResolvedKafkaListenerRegistrationSupport endpointRegistrationSupport) {
        return new RemoteEndpointKafkaListenerRegistrationStrategy(endpointRegistrationSupport);
    }

    /** 空水印或自定义水印沿用全局地址；该策略始终匹配，因此必须位于策略链末尾。 */
    @Bean
    @ConditionalOnMissingBean(GlobalBootstrapKafkaListenerRegistrationStrategy.class)
    public GlobalBootstrapKafkaListenerRegistrationStrategy globalBootstrapKafkaListenerRegistrationStrategy() {
        return new GlobalBootstrapKafkaListenerRegistrationStrategy();
    }

    @Bean
    public RocseaKafkaListenerRegistrar rocseaKafkaListenerRegistrar(
            RocseaConsumerFactoryProvider provider,
            ObjectProvider<RocseaKafkaMetadataRegistryRegistrar> metadataRegistrarProvider,
            ObjectProvider<RocseaKafkaListenerRegistrationStrategy> strategyProvider) {
        // 注解处理器会在 Bean 后处理阶段提前创建；延迟发现策略可避免宿主扩展 Bean 错过 AOP 等后处理。
        return new RocseaKafkaListenerRegistrar(provider, metadataRegistrarProvider.getIfAvailable(),
                () -> strategyProvider.orderedStream().collect(Collectors.toList()));
    }

    @Bean
    public RocseaKafkaListenerProcessor rocseaKafkaListenerProcessor(
            RocseaKafkaListenerRegistrar listenerRegistrar) {
        return new RocseaKafkaListenerProcessor(listenerRegistrar);
    }
}
