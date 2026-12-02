// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rocsea.kafka.config.RocseaConsumerFactoryProvider;
import com.rocsea.kafka.config.RocseaKafkaConsumerProperties;
import com.rocsea.kafka.config.RocseaKafkaOffsetSkipProperties;
import com.rocsea.kafka.endpoint.HttpKafkaEndpointResolver;
import com.rocsea.kafka.endpoint.RocseaKafkaEndpointResolverProperties;
import com.rocsea.kafka.endpoint.KafkaEndpointResolver;
import com.rocsea.kafka.handler.RocseaKafkaOffsetSkipHandler;
import com.rocsea.kafka.http.JdkJsonHttpClient;
import com.rocsea.kafka.http.JsonHttpClient;
import com.rocsea.kafka.metadata.RocseaKafkaMetadataRegistryProperties;
import com.rocsea.kafka.metadata.RocseaKafkaMetadataRegistryRegistrar;
import com.rocsea.kafka.metadata.HttpMetadataRegistryClient;
import com.rocsea.kafka.metadata.MetadataRegistryClient;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.Executor;
import java.util.concurrent.ThreadPoolExecutor;

/**
 * Rocsea Kafka 共享基础设施配置。
 *
 * <p>这里集中提供注解监听和动态监听共同依赖的消费者工厂、端点解析、offset 跳点及元数据注册能力。
 * 元数据注册允许独立关闭，其他核心依赖则由 starter 提供默认实现或接受宿主覆盖。</p>
 */
@Configuration(proxyBeanMethods = false)
public class RocseaKafkaInfrastructureConfiguration {

    /**
     * Rocsea 专用消费者工厂提供器。
     *
     * <p>不要直接暴露 {@code ConsumerFactory} Bean，否则会抑制宿主应用 spring-kafka 的默认自动装配。</p>
     */
    @Bean
    @ConditionalOnMissingBean(RocseaConsumerFactoryProvider.class)
    public RocseaConsumerFactoryProvider rocseaConsumerFactoryProvider(RocseaKafkaConsumerProperties properties) {
        return new RocseaConsumerFactoryProvider(properties);
    }

    /** 默认 端点解析服务 端点解析器；宿主可以提供同类型 Bean 覆盖远程实现。 */
    @Bean
    @ConditionalOnMissingBean(KafkaEndpointResolver.class)
    public KafkaEndpointResolver kafkaEndpointResolver(RocseaKafkaEndpointResolverProperties properties,
                                                        JsonHttpClient httpClient) {
        return new HttpKafkaEndpointResolver(properties.getUrl(), properties, httpClient);
    }

    /** 内部 HTTP 调用共享 JSON 编码和响应资源释放，宿主可替换以接入统一网关能力。 */
    @Bean
    @ConditionalOnMissingBean(JsonHttpClient.class)
    public JsonHttpClient jsonHttpClient() {
        return new JdkJsonHttpClient(new ObjectMapper());
    }

    /** offset 跳点处理是所有监听入口共享的基础能力。 */
    @Bean
    public RocseaKafkaOffsetSkipHandler rocseaOffsetSkipHandler(RocseaKafkaOffsetSkipProperties properties) {
        return new RocseaKafkaOffsetSkipHandler(properties);
    }

    /** 显式配置 enabled=true 时创建元数据登记线程池。 */
    @Bean
    @ConditionalOnProperty(prefix = "rocsea.kafka.metadata-registry", name = "enabled",
            havingValue = "true")
    public ThreadPoolTaskExecutor rocseaKafkaMetadataRegistryExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        // 保持元数据登记串行，避免同一监听器的登记请求在外部服务侧发生乱序。
        executor.setCorePoolSize(1);
        executor.setMaxPoolSize(1);
        executor.setQueueCapacity(100);
        executor.setThreadNamePrefix("rocsea-metadata-registry-");
        executor.setRejectedExecutionHandler(new ThreadPoolExecutor.AbortPolicy());
        executor.setWaitForTasksToCompleteOnShutdown(false);
        return executor;
    }

    @Bean
    @ConditionalOnProperty(prefix = "rocsea.kafka.metadata-registry", name = "enabled",
            havingValue = "true")
    @ConditionalOnMissingBean(MetadataRegistryClient.class)
    public MetadataRegistryClient metadataRegistryClient(RocseaKafkaMetadataRegistryProperties properties,
                                                         JsonHttpClient httpClient) {
        return new HttpMetadataRegistryClient(properties, httpClient);
    }

    @Bean
    @ConditionalOnProperty(prefix = "rocsea.kafka.metadata-registry", name = "enabled",
            havingValue = "true")
    public RocseaKafkaMetadataRegistryRegistrar rocseaKafkaMetadataRegistryRegistrar(
            MetadataRegistryClient metadataRegistryClient,
            @Qualifier("rocseaKafkaMetadataRegistryExecutor") Executor executor) {
        return new RocseaKafkaMetadataRegistryRegistrar(metadataRegistryClient, executor);
    }
}
