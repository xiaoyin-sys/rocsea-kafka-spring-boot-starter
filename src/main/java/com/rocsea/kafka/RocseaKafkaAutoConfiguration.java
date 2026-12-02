// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka;

import com.rocsea.kafka.config.RocseaKafkaConsumerProperties;
import com.rocsea.kafka.config.RocseaKafkaOffsetSkipProperties;
import com.rocsea.kafka.endpoint.RocseaKafkaEndpointResolverProperties;
import com.rocsea.kafka.metadata.RocseaKafkaMetadataRegistryProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

/**
 * Rocsea Kafka 自动配置统一入口。
 *
 * <p>该入口保持为 {@code spring.factories} 唯一登记项，宿主应用可以整体启用或排除 starter；
 * 具体 Bean 按基础设施、注解监听和动态监听拆分到内部配置模块，避免不同业务能力相互耦合。</p>
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties({
        RocseaKafkaOffsetSkipProperties.class,
        RocseaKafkaConsumerProperties.class,
        RocseaKafkaMetadataRegistryProperties.class,
        RocseaKafkaEndpointResolverProperties.class
})
@Import({
        RocseaKafkaInfrastructureConfiguration.class,
        RocseaKafkaAnnotationListenerConfiguration.class,
        RocseaKafkaDynamicListenerConfiguration.class
})
public class RocseaKafkaAutoConfiguration {
}
