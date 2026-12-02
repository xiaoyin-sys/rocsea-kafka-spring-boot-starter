// Modified for Rocsea Kafka Spring Boot Starter 1.0.0.
package com.rocsea.kafka.processor;

import com.rocsea.kafka.config.RocseaConsumerFactoryProvider;
import com.rocsea.kafka.config.RocseaKafkaConsumerTuning;
import com.rocsea.kafka.endpoint.model.TopicEndpoint;
import com.rocsea.kafka.exception.UnrecognizedMessageListenerException;
import com.rocsea.kafka.handler.RocseaKafkaOffsetSkipHandler;
import com.rocsea.kafka.listener.RocseaBatchOrderlyListener;
import com.rocsea.kafka.listener.KafkaBatchMessageListener;
import com.rocsea.kafka.metadata.RocseaKafkaMetadataRegistryRegistrar;
import com.rocsea.kafka.model.MessageListenerType;
import com.rocsea.kafka.processor.strategy.RocseaKafkaListenerRegistrationStrategy;
import com.rocsea.kafka.processor.strategy.RocseaKafkaListenerRegistrationStrategyChain;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationContext;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.util.StringUtils;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Rocsea Kafka 监听器注册器。
 *
 * <p>处理器只负责发现注解并延迟到容器刷新后触发注册；真正的端点选择、容器创建和元数据登记
 * 统一放到注册器中。这样新增端点选择规则时只需要增加注册策略，不再反复修改处理器构造方法。</p>
 */
public class RocseaKafkaListenerRegistrar {

    private static final Logger logger = LoggerFactory.getLogger(RocseaKafkaListenerRegistrar.class);

    private final RocseaConsumerFactoryProvider consumerFactoryProvider;
    private final RocseaKafkaMetadataRegistryRegistrar metadataRegistryRegistrar;
    private final RocseaKafkaListenerRegistrationStrategyChain strategyChain;
    private RocseaKafkaOffsetSkipHandler offsetSkipHandler;

    public RocseaKafkaListenerRegistrar(RocseaConsumerFactoryProvider consumerFactoryProvider,
                                        RocseaKafkaMetadataRegistryRegistrar metadataRegistryRegistrar,
                                        Supplier<List<RocseaKafkaListenerRegistrationStrategy>> strategySupplier) {
        this.consumerFactoryProvider = consumerFactoryProvider;
        this.metadataRegistryRegistrar = metadataRegistryRegistrar;
        this.strategyChain = new RocseaKafkaListenerRegistrationStrategyChain(strategySupplier);
    }

    public void setOffsetSkipHandler(RocseaKafkaOffsetSkipHandler offsetSkipHandler) {
        this.offsetSkipHandler = offsetSkipHandler;
    }

    public RocseaConsumerFactoryProvider getConsumerFactoryProvider() {
        return consumerFactoryProvider;
    }

    public void register(ApplicationContext applicationContext, RocseaKafkaListenerRegistration registration) {
        strategyChain.register(applicationContext, registration, this);
    }

    /**
     * 获取监听器声明的调优参数，不在这里决定 Kafka 地址。
     * 调优地址为空时是否解析端点取决于水印语义，必须交由策略层选择，避免默认水印绕过端点映射。
     */
    public RocseaKafkaConsumerTuning resolveConsumerTuning(ApplicationContext applicationContext,
                                                            String tuningBeanName) {
        return applicationContext.getBean(tuningBeanName, RocseaKafkaConsumerTuning.class);
    }

    public void registerListener(RocseaKafkaListenerRegistration registration,
                                 String[] topics,
                                 ConsumerFactory<Object, Object> consumerFactory) {
        registerListener(registration.getBean(), topics, registration.getGroupId(),
                registration.getConsumerThreads(), consumerFactory);
    }

    protected void registerListener(Object bean,
                                    String[] topics,
                                    String groupId,
                                    int consumerThreads,
                                    ConsumerFactory<Object, Object> consumerFactory) {
        if (topics == null || topics.length == 0) {
            throw new IllegalArgumentException("没有指定topic");
        }

        if (Objects.isNull(groupId)) {
            throw new IllegalArgumentException("没有指定groupId");
        }

        if (consumerThreads <= 0) {
            throw new IllegalArgumentException("消费者线程数必须大于0");
        }

        ContainerProperties containerProps = new ContainerProperties(topics);
        containerProps.setGroupId(groupId);
        MessageListenerType listenerType = getMessageListenerType(bean);
        if (listenerType == MessageListenerType.BATCH_ORDERLY) {
            containerProps.setAckMode(ContainerProperties.AckMode.MANUAL);
        }

        ConcurrentMessageListenerContainer<Object, Object> container =
                new ConcurrentMessageListenerContainer<>(consumerFactory, containerProps);
        container.setConcurrency(consumerThreads);

        String instanceKey = consumerFactoryProvider.resolveInstanceKey(consumerFactory);
        if (listenerType.equals(MessageListenerType.BATCH_ORDERLY)) {
            container.setupMessageListener(new KafkaBatchMessageListener(
                    (RocseaBatchOrderlyListener) bean,
                    offsetSkipHandler,
                    groupId,
                    instanceKey));
        } else {
            throw new UnrecognizedMessageListenerException("不能识别的MessageListener: " + bean.getClass().getName());
        }
        container.start();

        // 容器启动后再异步登记元数据，避免平台登记异常影响业务监听器启动。
        try {
            if (metadataRegistryRegistrar != null) {
                metadataRegistryRegistrar.registerAsync(instanceKey, groupId, topics, consumerFactory);
            }
        } catch (Exception e) {
            logger.error("failed to submit metadata registry async task. instanceKey={}, groupId={}", instanceKey, groupId, e);
        }
    }

    public static Map<String, List<String>> groupTopicsByAddress(List<TopicEndpoint> endpoints) {
        Map<String, List<String>> topicsByAddress = new LinkedHashMap<>();
        for (TopicEndpoint endpoint : endpoints) {
            topicsByAddress.computeIfAbsent(endpoint.getEndpointAddress(), key -> new ArrayList<>())
                    .add(endpoint.getTopic());
        }
        return topicsByAddress;
    }

    public static void validateResolvedEndpoints(String[] requestedTopics, List<TopicEndpoint> endpoints) {
        if (endpoints == null || endpoints.size() != requestedTopics.length) {
            throw new IllegalStateException("端点解析结果数量与请求 Topic 不一致");
        }
        Map<String, TopicEndpoint> byTopic = new LinkedHashMap<>();
        for (TopicEndpoint endpoint : endpoints) {
            if (endpoint == null || !StringUtils.hasText(endpoint.getTopic())
                    || !StringUtils.hasText(endpoint.getEndpointAddress())) {
                throw new IllegalStateException("端点解析结果缺少 Topic 或 endpointAddress");
            }
            if (byTopic.put(endpoint.getTopic(), endpoint) != null) {
                throw new IllegalStateException("端点解析结果包含重复 Topic: " + endpoint.getTopic());
            }
        }
        for (String requestedTopic : requestedTopics) {
            if (!byTopic.containsKey(requestedTopic)) {
                throw new IllegalStateException("端点解析结果缺少请求 Topic: " + requestedTopic);
            }
        }
    }

    private MessageListenerType getMessageListenerType(Object bean) {
        if (bean instanceof RocseaBatchOrderlyListener) {
            return MessageListenerType.BATCH_ORDERLY;
        }
        return MessageListenerType.UNKNOWN;
    }

}
