// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.processor.strategy;

import com.rocsea.kafka.endpoint.RocseaKafkaEndpointResolverProperties;
import com.rocsea.kafka.endpoint.KafkaEndpointResolver;
import com.rocsea.kafka.endpoint.model.TopicEndpoint;
import com.rocsea.kafka.processor.RocseaKafkaListenerRegistration;
import com.rocsea.kafka.processor.RocseaKafkaListenerRegistrar;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.ConsumerFactory;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * 需要按 Topic 解析实际 Kafka 端点的注册支持。
 *
 * <p>所有 Topic 必须先完成解析和校验，再创建任一容器；这样当一个监听器的多个 Topic 跨集群且
 * 任一解析失败时，不会留下只消费部分业务数据的半启动状态。消费者参数由调用策略提供，
 * 使默认参数和专属调优参数可以共用相同的端点原子注册规则。</p>
 */
public class EndpointResolvedKafkaListenerRegistrationSupport {

    private static final Logger logger =
            LoggerFactory.getLogger(EndpointResolvedKafkaListenerRegistrationSupport.class);

    private final KafkaEndpointResolver endpointResolver;
    private final RocseaKafkaEndpointResolverProperties properties;

    public EndpointResolvedKafkaListenerRegistrationSupport(KafkaEndpointResolver endpointResolver) {
        this(endpointResolver, new RocseaKafkaEndpointResolverProperties());
    }

    public EndpointResolvedKafkaListenerRegistrationSupport(
            KafkaEndpointResolver endpointResolver,
            RocseaKafkaEndpointResolverProperties properties) {
        this.endpointResolver = endpointResolver;
        this.properties = properties;
    }

    public void register(RocseaKafkaListenerRegistration registration,
                         RocseaKafkaListenerRegistrar registrar,
                         Function<String, ConsumerFactory<Object, Object>> factorySelector) {
        if (endpointResolver == null) {
            throw new IllegalStateException("默认水印监听器缺少 KafkaEndpointResolver，bean="
                    + registration.getBeanName() + "，topics=" + Arrays.toString(registration.getTopics()));
        }

        List<TopicEndpoint> endpoints;
        try {
            endpoints = endpointResolver.resolve(Arrays.asList(registration.getTopics()));
            RocseaKafkaListenerRegistrar.validateResolvedEndpoints(registration.getTopics(), endpoints);
        } catch (RuntimeException e) {
            String message = "默认水印 Topic 端点解析失败，bean=" + registration.getBeanName()
                    + "，topics=" + Arrays.toString(registration.getTopics()) + "，原因=" + e.getMessage();
            if (properties.isFailFast()) {
                throw new IllegalStateException(message, e);
            }
            // 无法确认真实集群时只能跳过整个监听器，禁止用全局地址或部分成功结果继续注册。
            logger.warn("默认水印 Topic 端点解析失败，已跳过监听器注册，bean={}，topics={}，failFast=false",
                    registration.getBeanName(), Arrays.toString(registration.getTopics()), e);
            return;
        }

        Map<String, List<String>> topicsByAddress = RocseaKafkaListenerRegistrar.groupTopicsByAddress(endpoints);
        for (Map.Entry<String, List<String>> group : topicsByAddress.entrySet()) {
            ConsumerFactory<Object, Object> factory = factorySelector.apply(group.getKey());
            registrar.registerListener(registration, group.getValue().toArray(new String[0]), factory);
        }
    }
}
